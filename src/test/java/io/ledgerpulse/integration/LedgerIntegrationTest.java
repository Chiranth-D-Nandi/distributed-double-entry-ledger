package io.ledgerpulse.integration;

import io.ledgerpulse.api.dto.AccountResponse;
import io.ledgerpulse.api.dto.CaptureHoldRequest;
import io.ledgerpulse.api.dto.CreateAccountRequest;
import io.ledgerpulse.api.dto.CreateHoldRequest;
import io.ledgerpulse.api.dto.CreateJournalEntryRequest;
import io.ledgerpulse.api.dto.HoldResponse;
import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.domain.AccountType;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.HoldStatus;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.domain.ReconciliationReport;
import io.ledgerpulse.exception.DuplicateReversalException;
import io.ledgerpulse.exception.IdempotencyConflictException;
import io.ledgerpulse.exception.InsufficientFundsException;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.service.AccountService;
import io.ledgerpulse.service.HoldService;
import io.ledgerpulse.service.JournalService;
import io.ledgerpulse.service.OutboxRelayWorker;
import io.ledgerpulse.service.ReconciliationService;
import io.ledgerpulse.service.ShardRollupService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LedgerIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    AccountService accountService;

    @Autowired
    JournalService journalService;

    @Autowired
    HoldService holdService;

    @Autowired
    OutboxRelayWorker outboxRelayWorker;

    @Autowired
    ShardRollupService shardRollupService;

    @Autowired
    ReconciliationService reconciliationService;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    PlatformTransactionManager txManager;

    @Test
    void databaseTriggersEnforceZeroSumAndStrictImmutability() {
        AccountResponse a1 = accountService.createAccount(new CreateAccountRequest(
                "TRIG-A1-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 5000));
        AccountResponse a2 = accountService.createAccount(new CreateAccountRequest(
                "TRIG-A2-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 0));

        // 1. Raw SQL unbalanced journal entry MUST fail at COMMIT via DEFERRABLE constraint trigger
        TransactionTemplate tx = new TransactionTemplate(txManager);
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            UUID badEntryId = UUID.randomUUID();
            jdbcTemplate.update(
                    "INSERT INTO journal_entries (journal_entry_id, idempotency_key, entry_type) VALUES (?, ?, 'POSTING')",
                    badEntryId, "raw-bad-" + badEntryId);
            jdbcTemplate.update(
                    "INSERT INTO ledger_postings (posting_id, journal_entry_id, account_id, currency, direction, amount_minor) " +
                            "VALUES (?, ?, ?, 'USD', 'DEBIT', 500)",
                    UUID.randomUUID(), badEntryId, a1.accountId());
            jdbcTemplate.update(
                    "INSERT INTO ledger_postings (posting_id, journal_entry_id, account_id, currency, direction, amount_minor) " +
                            "VALUES (?, ?, ?, 'USD', 'CREDIT', 400)",
                    UUID.randomUUID(), badEntryId, a2.accountId());
        })).isInstanceOf(org.springframework.transaction.TransactionSystemException.class)
                .rootCause()
                .hasMessageContaining("zero-sum invariant violated");

        // 2. Post a valid entry, then attempt raw SQL UPDATE / DELETE -> MUST fail via immutability trigger
        var validOutcome = journalService.postEntry("trig-valid-" + UUID.randomUUID(),
                new CreateJournalEntryRequest("TRIG-REF", Map.of(), List.of(
                        new PostingLegRequest(a1.accountId(), "USD", PostingDirection.DEBIT, 1000),
                        new PostingLegRequest(a2.accountId(), "USD", PostingDirection.CREDIT, 1000)
                )), ConcurrencyStrategyType.ORDERED_LOCKING);

        UUID entryId = validOutcome.body().journalEntryId();
        assertThatThrownBy(() -> jdbcTemplate.update(
                "UPDATE ledger_postings SET amount_minor = 9999 WHERE journal_entry_id = ?", entryId))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("strictly append-only and immutable");

        assertThatThrownBy(() -> jdbcTemplate.update(
                "DELETE FROM ledger_postings WHERE journal_entry_id = ?", entryId))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("strictly append-only and immutable");

        assertThatThrownBy(() -> jdbcTemplate.update(
                "DELETE FROM journal_entries WHERE journal_entry_id = ?", entryId))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("strictly append-only and immutable");
    }

    @Test
    void twoPhaseHoldLifecyclePartialCaptureVoidAndExpiry() {
        AccountResponse customer = accountService.createAccount(new CreateAccountRequest(
                "HOLD-CUST-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 10000));
        AccountResponse merchant = accountService.createAccount(new CreateAccountRequest(
                "HOLD-MERCH-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 0));

        // 1. Reserve 6000
        var holdRes = holdService.createHold("hold-create-" + UUID.randomUUID(),
                new CreateHoldRequest(customer.accountId(), merchant.accountId(), "USD", 6000, 300));
        UUID holdId = holdRes.body().holdId();
        assertThat(holdRes.body().status()).isEqualTo(HoldStatus.PENDING);

        AccountResponse afterReserve = accountService.getAccount(customer.accountId());
        assertThat(afterReserve.postedBalanceMinor()).isEqualTo(10000);
        assertThat(afterReserve.pendingDebitHoldsMinor()).isEqualTo(6000);
        assertThat(afterReserve.availableBalanceMinor()).isEqualTo(4000);

        // 2. Partial capture 4000
        var capRes = holdService.captureHold("hold-cap-" + UUID.randomUUID(), holdId, new CaptureHoldRequest(4000L));
        assertThat(capRes.body().status()).isEqualTo(HoldStatus.PARTIALLY_CAPTURED);
        assertThat(capRes.body().capturedMinor()).isEqualTo(4000);
        assertThat(capRes.body().remainingMinor()).isEqualTo(2000);

        // 3. Void remaining 2000
        var voidRes = holdService.voidHold("hold-void-" + UUID.randomUUID(), holdId);
        assertThat(voidRes.body().status()).isEqualTo(HoldStatus.VOIDED);

        AccountResponse afterVoid = accountService.getAccount(customer.accountId());
        assertThat(afterVoid.postedBalanceMinor()).isEqualTo(6000);
        assertThat(afterVoid.pendingDebitHoldsMinor()).isEqualTo(0);
        assertThat(afterVoid.availableBalanceMinor()).isEqualTo(6000);
        assertThat(accountService.getAccount(merchant.accountId()).postedBalanceMinor()).isEqualTo(4000);

        // 4. Expiry sweep
        var expHold = holdService.createHold("hold-exp-" + UUID.randomUUID(),
                new CreateHoldRequest(customer.accountId(), merchant.accountId(), "USD", 1000, 300));
        jdbcTemplate.update("UPDATE authorization_holds SET expires_at = ? WHERE hold_id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)), expHold.body().holdId());

        int swept = holdService.sweepExpiredHolds();
        assertThat(swept).isGreaterThanOrEqualTo(1);
        assertThat(holdService.getHold(expHold.body().holdId()).status()).isEqualTo(HoldStatus.EXPIRED);
        assertThat(accountService.getAccount(customer.accountId()).pendingDebitHoldsMinor()).isEqualTo(0);
    }

    @Test
    void racingIdempotencyAndPayloadMismatchConflict() throws Exception {
        AccountResponse a1 = accountService.createAccount(new CreateAccountRequest(
                "IDEM-A1-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 50000));
        AccountResponse a2 = accountService.createAccount(new CreateAccountRequest(
                "IDEM-A2-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 0));

        String sharedKey = "race-key-" + UUID.randomUUID();
        CreateJournalEntryRequest req = new CreateJournalEntryRequest("RACE-REF", Map.of(), List.of(
                new PostingLegRequest(a1.accountId(), "USD", PostingDirection.DEBIT, 1500),
                new PostingLegRequest(a2.accountId(), "USD", PostingDirection.CREDIT, 1500)
        ));

        int threads = 20;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<IdempotencyOutcome<JournalEntryResponse>>> futures = new ArrayList<>();

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    return journalService.postEntry(sharedKey, req, ConcurrencyStrategyType.ORDERED_LOCKING);
                }));
            }
            ready.await();
            go.countDown();

            int freshCount = 0;
            int replayCount = 0;
            UUID firstEntryId = null;
            for (var f : futures) {
                var res = f.get();
                if (firstEntryId == null) {
                    firstEntryId = res.body().journalEntryId();
                } else {
                    assertThat(res.body().journalEntryId()).isEqualTo(firstEntryId);
                }
                if (res.replayed()) replayCount++;
                else freshCount++;
            }
            assertThat(freshCount).isEqualTo(1);
            assertThat(replayCount).isEqualTo(19);
        }

        // Balance must only be debited ONCE
        assertThat(accountService.getAccount(a1.accountId()).postedBalanceMinor()).isEqualTo(48500);

        // Tampered payload with same Idempotency-Key -> 409 Conflict
        CreateJournalEntryRequest tampered = new CreateJournalEntryRequest("RACE-REF", Map.of(), List.of(
                new PostingLegRequest(a1.accountId(), "USD", PostingDirection.DEBIT, 9999),
                new PostingLegRequest(a2.accountId(), "USD", PostingDirection.CREDIT, 9999)
        ));
        assertThatThrownBy(() -> journalService.postEntry(sharedKey, tampered, ConcurrencyStrategyType.ORDERED_LOCKING))
                .isInstanceOf(IdempotencyConflictException.class);
    }

    @Test
    void concurrentOverdraftProtectionPreventsNegativeBalance() throws Exception {
        AccountResponse source = accountService.createAccount(new CreateAccountRequest(
                "OVD-SRC-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 1000));
        AccountResponse dest = accountService.createAccount(new CreateAccountRequest(
                "OVD-DST-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 0));

        int threads = 50;
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    go.await();
                    try {
                        journalService.postEntry("ovd-" + idx + "-" + UUID.randomUUID(),
                                new CreateJournalEntryRequest("OVD", Map.of(), List.of(
                                        new PostingLegRequest(source.accountId(), "USD", PostingDirection.DEBIT, 100),
                                        new PostingLegRequest(dest.accountId(), "USD", PostingDirection.CREDIT, 100)
                                )), ConcurrencyStrategyType.ORDERED_LOCKING);
                        succeeded.incrementAndGet();
                    } catch (InsufficientFundsException ex) {
                        rejected.incrementAndGet();
                    }
                    return null;
                }));
            }
            go.countDown();
            for (var f : futures) f.get();
        }

        assertThat(succeeded.get()).isEqualTo(10);
        assertThat(rejected.get()).isEqualTo(40);
        assertThat(accountService.getAccount(source.accountId()).postedBalanceMinor()).isEqualTo(0);
        assertThat(accountService.getAccount(dest.accountId()).postedBalanceMinor()).isEqualTo(1000);
    }

    @Test
    void allThreeStrategiesReversalOutboxKafkaAndReconciliationPass() throws Exception {
        AccountResponse src = accountService.createAccount(new CreateAccountRequest(
                "STRAT-SRC-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, 100_000));
        AccountResponse hotMerchant = accountService.createAccount(new CreateAccountRequest(
                "STRAT-HOT-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, true, 16, 0));

        // 1. ORDERED_LOCKING + Reversal idempotency
        var e1 = journalService.postEntry("s-ord-" + UUID.randomUUID(),
                new CreateJournalEntryRequest("ORD", Map.of(), List.of(
                        new PostingLegRequest(src.accountId(), "USD", PostingDirection.DEBIT, 1000),
                        new PostingLegRequest(hotMerchant.accountId(), "USD", PostingDirection.CREDIT, 1000)
                )), ConcurrencyStrategyType.ORDERED_LOCKING);
        journalService.reverseEntry("rev-1-" + UUID.randomUUID(), e1.body().journalEntryId(), ConcurrencyStrategyType.ORDERED_LOCKING);
        assertThatThrownBy(() -> journalService.reverseEntry("rev-2-" + UUID.randomUUID(),
                e1.body().journalEntryId(), ConcurrencyStrategyType.ORDERED_LOCKING))
                .isInstanceOf(DuplicateReversalException.class);

        // 2. SERIALIZABLE_SSI
        journalService.postEntry("s-ssi-" + UUID.randomUUID(),
                new CreateJournalEntryRequest("SSI", Map.of(), List.of(
                        new PostingLegRequest(src.accountId(), "USD", PostingDirection.DEBIT, 2500),
                        new PostingLegRequest(hotMerchant.accountId(), "USD", PostingDirection.CREDIT, 2500)
                )), ConcurrencyStrategyType.SERIALIZABLE_SSI);

        // 3. SHARDED_MICROBATCH + Rollup
        journalService.postEntry("s-mb-" + UUID.randomUUID(),
                new CreateJournalEntryRequest("MB", Map.of(), List.of(
                        new PostingLegRequest(src.accountId(), "USD", PostingDirection.DEBIT, 3500),
                        new PostingLegRequest(hotMerchant.accountId(), "USD", PostingDirection.CREDIT, 3500)
                )), ConcurrencyStrategyType.SHARDED_MICROBATCH);

        assertThat(accountService.getAccount(hotMerchant.accountId()).postedBalanceMinor()).isEqualTo(6000);
        shardRollupService.rollupShards();
        assertThat(accountService.getAccount(hotMerchant.accountId()).postedBalanceMinor()).isEqualTo(6000);

        // 4. Outbox -> Kafka/Redpanda -> Consumer (poll up to 15s for initial consumer group rebalance)
        outboxRelayWorker.pollAndPublish();
        Integer consumed = 0;
        for (int i = 0; i < 30; i++) {
            consumed = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM consumed_events", Integer.class);
            if (consumed != null && consumed > 0) {
                break;
            }
            Thread.sleep(500);
        }
        assertThat(consumed).isNotNull().isGreaterThan(0);

        // 5. Full Reconciliation Auditor
        ReconciliationReport report = reconciliationService.reconcile();
        assertThat(report.status()).isEqualTo("PASSED");
        assertThat(report.zeroSumViolations()).isZero();
        assertThat(report.balanceDriftCount()).isZero();
        assertThat(report.holdDriftCount()).isZero();
        assertThat(report.orphanedOutboxCount()).isZero();
    }
}
