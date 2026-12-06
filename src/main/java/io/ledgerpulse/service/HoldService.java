package io.ledgerpulse.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.ledgerpulse.api.dto.CaptureHoldRequest;
import io.ledgerpulse.api.dto.CreateHoldRequest;
import io.ledgerpulse.api.dto.HoldResponse;
import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.config.MetricsConfig;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.AuthorizationHold;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.domain.HoldStatus;
import io.ledgerpulse.domain.JournalEntry;
import io.ledgerpulse.domain.LedgerPosting;
import io.ledgerpulse.domain.OutboxEvent;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.exception.AccountNotFoundException;
import io.ledgerpulse.exception.CurrencyMismatchException;
import io.ledgerpulse.exception.HoldNotFoundException;
import io.ledgerpulse.exception.InsufficientFundsException;
import io.ledgerpulse.exception.InvalidHoldStateException;
import io.ledgerpulse.idempotency.CanonicalHashUtil;
import io.ledgerpulse.idempotency.IdempotencyService;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.repository.AccountRepository;
import io.ledgerpulse.repository.AccountRepository.BalanceDelta;
import io.ledgerpulse.repository.HoldRepository;
import io.ledgerpulse.repository.JournalRepository;
import io.ledgerpulse.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class HoldService {

    private static final Logger log = LoggerFactory.getLogger(HoldService.class);

    private final TransactionTemplate txTemplate;
    private final AccountRepository accountRepository;
    private final HoldRepository holdRepository;
    private final JournalRepository journalRepository;
    private final OutboxRepository outboxRepository;
    private final IdempotencyService idempotencyService;
    private final CanonicalHashUtil hashUtil;
    private final ObjectMapper objectMapper;
    private final LedgerProperties properties;
    private final MetricsConfig metrics;

    public HoldService(
            PlatformTransactionManager txManager,
            AccountRepository accountRepository,
            HoldRepository holdRepository,
            JournalRepository journalRepository,
            OutboxRepository outboxRepository,
            IdempotencyService idempotencyService,
            CanonicalHashUtil hashUtil,
            ObjectMapper objectMapper,
            LedgerProperties properties,
            MetricsConfig metrics
    ) {
        this.txTemplate = new TransactionTemplate(txManager);
        this.txTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.accountRepository = accountRepository;
        this.holdRepository = holdRepository;
        this.journalRepository = journalRepository;
        this.outboxRepository = outboxRepository;
        this.idempotencyService = idempotencyService;
        this.hashUtil = hashUtil;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
    }

    public IdempotencyOutcome<HoldResponse> createHold(String idempotencyKey, CreateHoldRequest req) {
        String sha256 = hashUtil.sha256Hex(req);
        Optional<IdempotencyOutcome<HoldResponse>> cached =
                idempotencyService.checkRedisFastPath(idempotencyKey, sha256, HoldResponse.class);
        if (cached.isPresent()) {
            return cached.get();
        }

        IdempotencyOutcome<HoldResponse> outcome = txTemplate.execute(status -> {
            Optional<IdempotencyOutcome<HoldResponse>> existing =
                    idempotencyService.lockAndCheckInTransaction(idempotencyKey, sha256, HoldResponse.class);
            if (existing.isPresent()) {
                return existing.get();
            }

            Map<UUID, Account> locked = accountRepository.lockAccountsInOrder(
                    List.of(req.sourceAccountId(), req.destinationAccountId()));
            Account source = locked.get(req.sourceAccountId());
            if (source == null) {
                throw new AccountNotFoundException(req.sourceAccountId());
            }
            Account dest = locked.get(req.destinationAccountId());
            if (dest == null) {
                throw new AccountNotFoundException(req.destinationAccountId());
            }
            if (!source.currency().equals(req.currency()) || !dest.currency().equals(req.currency())) {
                throw new CurrencyMismatchException("Hold currency " + req.currency() + " does not match accounts.");
            }
            if (!source.allowNegativeBalance() && source.availableBalance() < req.amountMinor()) {
                throw new InsufficientFundsException(source.accountId(), source.availableBalance(), req.amountMinor());
            }

            Instant now = Instant.now();
            UUID holdId = UUID.randomUUID();
            AuthorizationHold hold = new AuthorizationHold(
                    holdId,
                    idempotencyKey,
                    req.sourceAccountId(),
                    req.destinationAccountId(),
                    req.currency(),
                    req.amountMinor(),
                    0L,
                    HoldStatus.PENDING,
                    now.plusSeconds(req.ttlSeconds()),
                    now,
                    now
            );

            holdRepository.insertHold(hold);
            accountRepository.applyBalanceDeltasBatch(Map.of(
                    source.accountId(), new BalanceDelta(0L, req.amountMinor(), 0L)
            ));

            HoldResponse response = HoldResponse.from(hold, null);
            outboxRepository.insertEventsBatch(List.of(buildOutbox("HOLD", holdId, "HOLD_RESERVED", response, now)));
            idempotencyService.saveInTransaction(idempotencyKey, "POST:/api/v1/holds", sha256, 201, response);

            return new IdempotencyOutcome<>(response, 201, false);
        });

        if (outcome != null && !outcome.replayed()) {
            metrics.recordCommitted(ConcurrencyStrategyType.ORDERED_LOCKING);
            idempotencyService.populateRedisCacheBestEffort(idempotencyKey, sha256, outcome.httpStatus(), outcome.body());
        }
        return outcome;
    }

    public IdempotencyOutcome<HoldResponse> captureHold(String idempotencyKey, UUID holdId, CaptureHoldRequest req) {
        Map<String, Object> hashInput = Map.of(
                "holdId", holdId.toString(),
                "amountMinor", req != null && req.amountMinor() != null ? req.amountMinor() : "FULL"
        );
        String sha256 = hashUtil.sha256Hex(hashInput);
        Optional<IdempotencyOutcome<HoldResponse>> cached =
                idempotencyService.checkRedisFastPath(idempotencyKey, sha256, HoldResponse.class);
        if (cached.isPresent()) {
            return cached.get();
        }

        IdempotencyOutcome<HoldResponse> outcome = txTemplate.execute(status -> {
            Optional<IdempotencyOutcome<HoldResponse>> existing =
                    idempotencyService.lockAndCheckInTransaction(idempotencyKey, sha256, HoldResponse.class);
            if (existing.isPresent()) {
                return existing.get();
            }

            AuthorizationHold hold = holdRepository.lockById(holdId)
                    .orElseThrow(() -> new HoldNotFoundException(holdId));

            if (hold.status() != HoldStatus.PENDING && hold.status() != HoldStatus.PARTIALLY_CAPTURED) {
                throw new InvalidHoldStateException("Hold " + holdId + " is in state " + hold.status() + " and cannot be captured.");
            }
            if (hold.expiresAt().isBefore(Instant.now())) {
                throw new InvalidHoldStateException("Hold " + holdId + " has expired at " + hold.expiresAt());
            }

            long remaining = hold.remainingMinor();
            long captureAmount = (req == null || req.amountMinor() == null) ? remaining : req.amountMinor();
            if (captureAmount <= 0 || captureAmount > remaining) {
                throw new InvalidHoldStateException("Capture amount " + captureAmount + " exceeds remaining hold " + remaining);
            }

            // Lock accounts in canonical UUID order
            accountRepository.lockAccountsInOrder(List.of(hold.sourceAccountId(), hold.destinationAccountId()));

            Instant now = Instant.now();
            long newCaptured = hold.capturedMinor() + captureAmount;
            // If partial capture is explicitly requested and < remaining, keep PARTIALLY_CAPTURED;
            // if full remaining is captured, transition to CAPTURED.
            HoldStatus newStatus = (newCaptured == hold.authorizedMinor()) ? HoldStatus.CAPTURED : HoldStatus.PARTIALLY_CAPTURED;

            UUID entryId = UUID.randomUUID();
            List<LedgerPosting> postings = List.of(
                    new LedgerPosting(UUID.randomUUID(), entryId, hold.sourceAccountId(), hold.currency(),
                            PostingDirection.DEBIT, captureAmount, now),
                    new LedgerPosting(UUID.randomUUID(), entryId, hold.destinationAccountId(), hold.currency(),
                            PostingDirection.CREDIT, captureAmount, now)
            );
            JournalEntry entry = new JournalEntry(
                    entryId,
                    "hold-capture-" + idempotencyKey,
                    EntryType.HOLD_CAPTURE,
                    "COMMITTED",
                    "HOLD:" + holdId,
                    ConcurrencyStrategyType.ORDERED_LOCKING.name(),
                    null,
                    "{}",
                    now,
                    postings
            );

            journalRepository.insertJournalEntriesBatch(List.of(entry));
            journalRepository.insertPostingsBatch(postings);
            accountRepository.applyBalanceDeltasBatch(Map.of(
                    hold.sourceAccountId(), new BalanceDelta(-captureAmount, -captureAmount, 0L),
                    hold.destinationAccountId(), new BalanceDelta(captureAmount, 0L, 0L)
            ));
            holdRepository.updateHoldState(holdId, newCaptured, newStatus, now);

            AuthorizationHold updatedHold = new AuthorizationHold(
                    hold.holdId(), hold.idempotencyKey(), hold.sourceAccountId(), hold.destinationAccountId(),
                    hold.currency(), hold.authorizedMinor(), newCaptured, newStatus, hold.expiresAt(),
                    hold.createdAt(), now
            );
            HoldResponse response = HoldResponse.from(updatedHold, entryId);
            outboxRepository.insertEventsBatch(List.of(buildOutbox("HOLD", holdId, "HOLD_CAPTURED", response, now)));
            idempotencyService.saveInTransaction(
                    idempotencyKey, "POST:/api/v1/holds/" + holdId + "/capture", sha256, 200, response);

            return new IdempotencyOutcome<>(response, 200, false);
        });

        if (outcome != null && !outcome.replayed()) {
            metrics.recordCommitted(ConcurrencyStrategyType.ORDERED_LOCKING);
            idempotencyService.populateRedisCacheBestEffort(idempotencyKey, sha256, outcome.httpStatus(), outcome.body());
        }
        return outcome;
    }

    public IdempotencyOutcome<HoldResponse> voidHold(String idempotencyKey, UUID holdId) {
        Map<String, Object> hashInput = Map.of("holdId", holdId.toString(), "action", "VOID");
        String sha256 = hashUtil.sha256Hex(hashInput);
        Optional<IdempotencyOutcome<HoldResponse>> cached =
                idempotencyService.checkRedisFastPath(idempotencyKey, sha256, HoldResponse.class);
        if (cached.isPresent()) {
            return cached.get();
        }

        IdempotencyOutcome<HoldResponse> outcome = txTemplate.execute(status -> {
            Optional<IdempotencyOutcome<HoldResponse>> existing =
                    idempotencyService.lockAndCheckInTransaction(idempotencyKey, sha256, HoldResponse.class);
            if (existing.isPresent()) {
                return existing.get();
            }

            AuthorizationHold hold = holdRepository.lockById(holdId)
                    .orElseThrow(() -> new HoldNotFoundException(holdId));

            if (hold.status() != HoldStatus.PENDING && hold.status() != HoldStatus.PARTIALLY_CAPTURED) {
                throw new InvalidHoldStateException("Hold " + holdId + " cannot be voided from state " + hold.status());
            }

            long remainingToRelease = hold.remainingMinor();
            accountRepository.lockAccountsInOrder(List.of(hold.sourceAccountId()));
            accountRepository.applyBalanceDeltasBatch(Map.of(
                    hold.sourceAccountId(), new BalanceDelta(0L, -remainingToRelease, 0L)
            ));

            Instant now = Instant.now();
            holdRepository.updateHoldState(holdId, hold.capturedMinor(), HoldStatus.VOIDED, now);

            AuthorizationHold updated = new AuthorizationHold(
                    hold.holdId(), hold.idempotencyKey(), hold.sourceAccountId(), hold.destinationAccountId(),
                    hold.currency(), hold.authorizedMinor(), hold.capturedMinor(), HoldStatus.VOIDED,
                    hold.expiresAt(), hold.createdAt(), now
            );
            HoldResponse response = HoldResponse.from(updated, null);
            outboxRepository.insertEventsBatch(List.of(buildOutbox("HOLD", holdId, "HOLD_VOIDED", response, now)));
            idempotencyService.saveInTransaction(
                    idempotencyKey, "POST:/api/v1/holds/" + holdId + "/void", sha256, 200, response);

            return new IdempotencyOutcome<>(response, 200, false);
        });

        if (outcome != null && !outcome.replayed()) {
            idempotencyService.populateRedisCacheBestEffort(idempotencyKey, sha256, outcome.httpStatus(), outcome.body());
        }
        return outcome;
    }

    @Scheduled(fixedDelayString = "${ledger.holds.expiry-sweep-interval-ms:2000}")
    public int sweepExpiredHolds() {
        Integer expiredCount = txTemplate.execute(status -> {
            List<AuthorizationHold> expired = holdRepository.lockExpiredPendingHolds(properties.holds().expiryBatchSize());
            if (expired.isEmpty()) {
                return 0;
            }
            Instant now = Instant.now();
            for (AuthorizationHold hold : expired) {
                long remaining = hold.remainingMinor();
                if (remaining > 0) {
                    accountRepository.lockAccountsInOrder(List.of(hold.sourceAccountId()));
                    accountRepository.applyBalanceDeltasBatch(Map.of(
                            hold.sourceAccountId(), new BalanceDelta(0L, -remaining, 0L)
                    ));
                }
                holdRepository.updateHoldState(hold.holdId(), hold.capturedMinor(), HoldStatus.EXPIRED, now);
                HoldResponse resp = HoldResponse.from(new AuthorizationHold(
                        hold.holdId(), hold.idempotencyKey(), hold.sourceAccountId(), hold.destinationAccountId(),
                        hold.currency(), hold.authorizedMinor(), hold.capturedMinor(), HoldStatus.EXPIRED,
                        hold.expiresAt(), hold.createdAt(), now
                ), null);
                outboxRepository.insertEventsBatch(List.of(buildOutbox("HOLD", hold.holdId(), "HOLD_EXPIRED", resp, now)));
            }
            return expired.size();
        });
        if (expiredCount != null && expiredCount > 0) {
            log.info("Expired {} stale authorization holds", expiredCount);
        }
        return expiredCount != null ? expiredCount : 0;
    }

    public HoldResponse getHold(UUID holdId) {
        AuthorizationHold hold = holdRepository.findById(holdId)
                .orElseThrow(() -> new HoldNotFoundException(holdId));
        return HoldResponse.from(hold, null);
    }

    private OutboxEvent buildOutbox(String aggType, UUID aggId, String eventType, Object payloadObj, Instant now) {
        String json;
        try {
            json = objectMapper.writeValueAsString(payloadObj);
        } catch (Exception e) {
            json = "{}";
        }
        return new OutboxEvent(
                UUID.randomUUID(),
                aggType,
                aggId,
                eventType,
                aggId.toString(),
                json,
                "PENDING",
                0,
                now,
                now,
                null
        );
    }
}
