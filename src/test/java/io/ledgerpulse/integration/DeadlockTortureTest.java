package io.ledgerpulse.integration;

import io.ledgerpulse.api.dto.AccountResponse;
import io.ledgerpulse.api.dto.CreateAccountRequest;
import io.ledgerpulse.api.dto.CreateJournalEntryRequest;
import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.domain.AccountType;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.domain.ReconciliationReport;
import io.ledgerpulse.service.AccountService;
import io.ledgerpulse.service.JournalService;
import io.ledgerpulse.service.ReconciliationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "ledger.outbox.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.datasource.hikari.leak-detection-threshold=0"
})
class DeadlockTortureTest extends AbstractIntegrationTest {

    @Autowired
    AccountService accountService;

    @Autowired
    JournalService journalService;

    @Autowired
    ReconciliationService reconciliationService;

    @Test
    void fiftyThousandOppositePairTransfersProduceZeroDeadlocksAndExactConservation() throws Exception {
        long initialEach = 100_000_000L;
        AccountResponse a = accountService.createAccount(new CreateAccountRequest(
                "TORTURE-A-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, initialEach));
        AccountResponse b = accountService.createAccount(new CreateAccountRequest(
                "TORTURE-B-" + UUID.randomUUID(), AccountType.LIABILITY, "USD", false, false, 0, initialEach));

        int totalTransfers = 50_000;
        int workers = 32;
        int perWorker = totalTransfers / workers;
        String runTag = UUID.randomUUID().toString().substring(0, 8);
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<String> firstError = new java.util.concurrent.atomic.AtomicReference<>();

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(workers);
            for (int w = 0; w < workers; w++) {
                final int workerId = w;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perWorker; i++) {
                        boolean forward = ((workerId + i) & 1) == 0;
                        UUID from = forward ? a.accountId() : b.accountId();
                        UUID to = forward ? b.accountId() : a.accountId();
                        try {
                            journalService.postEntry(
                                    "torture-" + runTag + "-" + workerId + "-" + i,
                                    new CreateJournalEntryRequest("TORTURE", Map.of(), List.of(
                                            new PostingLegRequest(from, "USD", PostingDirection.DEBIT, 10),
                                            new PostingLegRequest(to, "USD", PostingDirection.CREDIT, 10)
                                    )),
                                    ConcurrencyStrategyType.ORDERED_LOCKING
                            );
                            completed.incrementAndGet();
                        } catch (Exception ex) {
                            errors.incrementAndGet();
                            firstError.compareAndSet(null, ex.getClass().getName() + ": " + ex.getMessage());
                        }
                    }
                }));
            }
            for (var f : futures) {
                f.get();
            }
        }

        int remainder = totalTransfers - (perWorker * workers);
        for (int i = 0; i < remainder; i++) {
            journalService.postEntry(
                    "torture-" + runTag + "-rem-" + i,
                    new CreateJournalEntryRequest("TORTURE", Map.of(), List.of(
                            new PostingLegRequest(a.accountId(), "USD", PostingDirection.DEBIT, 10),
                            new PostingLegRequest(b.accountId(), "USD", PostingDirection.CREDIT, 10)
                    )),
                    ConcurrencyStrategyType.ORDERED_LOCKING
            );
            completed.incrementAndGet();
        }

        assertThat(errors.get()).as("First error: %s", firstError.get()).isZero();
        assertThat(completed.get()).isEqualTo(totalTransfers);

        long balA = accountService.getAccount(a.accountId()).postedBalanceMinor();
        long balB = accountService.getAccount(b.accountId()).postedBalanceMinor();
        assertThat(balA + balB).isEqualTo(initialEach * 2);

        ReconciliationReport report = reconciliationService.reconcile();
        assertThat(report.zeroSumViolations()).isZero();
        assertThat(report.balanceDriftCount()).isZero();
        assertThat(report.holdDriftCount()).isZero();
    }
}
