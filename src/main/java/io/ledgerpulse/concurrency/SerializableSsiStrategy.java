package io.ledgerpulse.concurrency;

import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.concurrency.LedgerPostingExecutor.PreparedEntry;
import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.config.MetricsConfig;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.exception.ConcurrencyExhaustedException;
import io.ledgerpulse.idempotency.IdempotencyService;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.repository.AccountRepository;
import java.sql.SQLException;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class SerializableSsiStrategy implements ClearingConcurrencyStrategy {

    private final TransactionTemplate ssiTxTemplate;
    private final AccountRepository accountRepository;
    private final LedgerPostingExecutor executor;
    private final IdempotencyService idempotencyService;
    private final LedgerProperties properties;
    private final MetricsConfig metrics;

    public SerializableSsiStrategy(
            PlatformTransactionManager txManager,
            AccountRepository accountRepository,
            LedgerPostingExecutor executor,
            IdempotencyService idempotencyService,
            LedgerProperties properties,
            MetricsConfig metrics
    ) {
        this.ssiTxTemplate = new TransactionTemplate(txManager);
        this.ssiTxTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_SERIALIZABLE);
        this.accountRepository = accountRepository;
        this.executor = executor;
        this.idempotencyService = idempotencyService;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Override
    public ConcurrencyStrategyType type() {
        return ConcurrencyStrategyType.SERIALIZABLE_SSI;
    }

    @Override
    public IdempotencyOutcome<JournalEntryResponse> executePosting(PostingCommand cmd) {
        executor.validateBalanced(cmd.request().postings());

        return metrics.txTimer(type()).record(() -> {
            int maxRetries = properties.concurrency().ssiMaxRetries();
            long baseBackoff = properties.concurrency().ssiBaseBackoffMs();
            long maxBackoff = properties.concurrency().ssiMaxBackoffMs();

            for (int attempt = 0; attempt <= maxRetries; attempt++) {
                try {
                    IdempotencyOutcome<JournalEntryResponse> outcome = ssiTxTemplate.execute(status -> {
                        Optional<IdempotencyOutcome<JournalEntryResponse>> existing =
                                idempotencyService.lockAndCheckInTransaction(
                                        cmd.idempotencyKey(), cmd.requestSha256(), JournalEntryResponse.class);
                        if (existing.isPresent()) {
                            return existing.get();
                        }

                        List<UUID> accountIds = executor.collectDistinctAccountIds(cmd.request().postings());
                        Map<UUID, Account> accounts = accountRepository.findAccountsWithoutLock(accountIds);

                        PreparedEntry prepared = executor.prepareEntry(
                                cmd, cmd.request().postings(), accounts, new HashMap<>(), type());
                        executor.persistBatchInTransaction(List.of(prepared));

                        return new IdempotencyOutcome<>(prepared.response(), 201, false);
                    });

                    if (outcome != null && !outcome.replayed()) {
                        metrics.recordCommitted(type());
                        idempotencyService.populateRedisCacheBestEffort(
                                cmd.idempotencyKey(), cmd.requestSha256(), outcome.httpStatus(), outcome.body());
                    }
                    return outcome;
                } catch (RuntimeException ex) {
                    if (isSerializationFailure(ex) && attempt < maxRetries) {
                        metrics.recordSsiRetry();
                        long cap = Math.min(maxBackoff, baseBackoff * (1L << Math.min(attempt, 6)));
                        long jitter = ThreadLocalRandom.current().nextLong(1, Math.max(2, cap + 1));
                        try {
                            Thread.sleep(jitter);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new ConcurrencyExhaustedException("Interrupted during SSI retry backoff");
                        }
                        continue;
                    }
                    if (isSerializationFailure(ex)) {
                        throw new ConcurrencyExhaustedException(
                                "PostgreSQL SERIALIZABLE SSI failed after " + maxRetries + " retries due to contention");
                    }
                    throw ex;
                }
            }
            throw new ConcurrencyExhaustedException("PostgreSQL SERIALIZABLE SSI retries exhausted");
        });
    }

    private boolean isSerializationFailure(Throwable ex) {
        if (ex instanceof ConcurrencyFailureException) {
            return true;
        }
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx && "40001".equals(sqlEx.getSQLState())) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }
}
