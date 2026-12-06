package io.ledgerpulse.concurrency;

import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.concurrency.LedgerPostingExecutor.PreparedEntry;
import io.ledgerpulse.config.MetricsConfig;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.idempotency.IdempotencyService;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.repository.AccountRepository;
import org.springframework.dao.DeadlockLoserDataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Component
public class OrderedLockingStrategy implements ClearingConcurrencyStrategy {

    private final TransactionTemplate txTemplate;
    private final AccountRepository accountRepository;
    private final LedgerPostingExecutor executor;
    private final IdempotencyService idempotencyService;
    private final MetricsConfig metrics;

    public OrderedLockingStrategy(
            PlatformTransactionManager txManager,
            AccountRepository accountRepository,
            LedgerPostingExecutor executor,
            IdempotencyService idempotencyService,
            MetricsConfig metrics
    ) {
        this.txTemplate = new TransactionTemplate(txManager);
        this.txTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.accountRepository = accountRepository;
        this.executor = executor;
        this.idempotencyService = idempotencyService;
        this.metrics = metrics;
    }

    @Override
    public ConcurrencyStrategyType type() {
        return ConcurrencyStrategyType.ORDERED_LOCKING;
    }

    @Override
    public IdempotencyOutcome<JournalEntryResponse> executePosting(PostingCommand cmd) {
        executor.validateBalanced(cmd.request().postings());

        return metrics.txTimer(type()).record(() -> {
            try {
                IdempotencyOutcome<JournalEntryResponse> outcome = txTemplate.execute(status -> {
                    Optional<IdempotencyOutcome<JournalEntryResponse>> existing =
                            idempotencyService.lockAndCheckInTransaction(
                                    cmd.idempotencyKey(), cmd.requestSha256(), JournalEntryResponse.class);
                    if (existing.isPresent()) {
                        return existing.get();
                    }

                    List<UUID> accountIds = executor.collectDistinctAccountIds(cmd.request().postings());
                    Map<UUID, Account> locked = accountRepository.lockAccountsInOrder(accountIds);

                    PreparedEntry prepared = executor.prepareEntry(
                            cmd, cmd.request().postings(), locked, new HashMap<>(), type());
                    executor.persistBatchInTransaction(List.of(prepared));

                    return new IdempotencyOutcome<>(prepared.response(), 201, false);
                });

                if (outcome != null && !outcome.replayed()) {
                    metrics.recordCommitted(type());
                    idempotencyService.populateRedisCacheBestEffort(
                            cmd.idempotencyKey(), cmd.requestSha256(), outcome.httpStatus(), outcome.body());
                }
                return outcome;
            } catch (DeadlockLoserDataAccessException ex) {
                metrics.recordDeadlock();
                throw ex;
            }
        });
    }
}
