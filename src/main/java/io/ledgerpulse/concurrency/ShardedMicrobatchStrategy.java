package io.ledgerpulse.concurrency;

import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.concurrency.LedgerPostingExecutor.PreparedEntry;
import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.config.MetricsConfig;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.idempotency.IdempotencyService;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.repository.AccountRepository;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Hot-account sub-sharding + bounded in-memory micro-batching clearing strategy.
 * Uses ReentrantLock + Condition (zero synchronized carrier-thread pinning under Java 21 Virtual Threads).
 */
@Component
public class ShardedMicrobatchStrategy implements ClearingConcurrencyStrategy {

    private static final class BatchItem {
        final PostingCommand command;
        final CompletableFuture<IdempotencyOutcome<JournalEntryResponse>> future = new CompletableFuture<>();

        BatchItem(PostingCommand command) {
            this.command = command;
        }
    }

    private final TransactionTemplate txTemplate;
    private final AccountRepository accountRepository;
    private final LedgerPostingExecutor executor;
    private final IdempotencyService idempotencyService;
    private final LedgerProperties properties;
    private final MetricsConfig metrics;

    private final ReentrantLock queueLock = new ReentrantLock();
    private final Condition batchReadyCondition = queueLock.newCondition();
    private final List<BatchItem> pendingQueue = new ArrayList<>();
    private boolean leaderActive = false;

    public ShardedMicrobatchStrategy(
            PlatformTransactionManager txManager,
            AccountRepository accountRepository,
            LedgerPostingExecutor executor,
            IdempotencyService idempotencyService,
            LedgerProperties properties,
            MetricsConfig metrics
    ) {
        this.txTemplate = new TransactionTemplate(txManager);
        this.txTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.accountRepository = accountRepository;
        this.executor = executor;
        this.idempotencyService = idempotencyService;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Override
    public ConcurrencyStrategyType type() {
        return ConcurrencyStrategyType.SHARDED_MICROBATCH;
    }

    @Override
    public IdempotencyOutcome<JournalEntryResponse> executePosting(PostingCommand cmd) {
        executor.validateBalanced(cmd.request().postings());

        return metrics.txTimer(type()).record(() -> {
            BatchItem item = new BatchItem(cmd);
            boolean isLeader = false;
            int maxBatch = properties.concurrency().microbatchMaxSize();
            long windowMs = properties.concurrency().microbatchWindowMs();

            queueLock.lock();
            try {
                pendingQueue.add(item);
                if (!leaderActive) {
                    leaderActive = true;
                    isLeader = true;
                } else if (pendingQueue.size() >= maxBatch) {
                    batchReadyCondition.signal();
                }
            } finally {
                queueLock.unlock();
            }

            if (isLeader) {
                runLeaderLoop(maxBatch, windowMs);
            }

            try {
                return item.future.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for micro-batch commit", e);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }
                throw new RuntimeException(e.getCause());
            }
        });
    }

    private void runLeaderLoop(int maxBatch, long windowMs) {
        while (true) {
            List<BatchItem> batch;
            queueLock.lock();
            try {
                long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(windowMs);
                while (pendingQueue.size() < maxBatch) {
                    long remaining = deadlineNanos - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    try {
                        batchReadyCondition.awaitNanos(remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                if (pendingQueue.isEmpty()) {
                    leaderActive = false;
                    return;
                }
                int take = Math.min(pendingQueue.size(), maxBatch);
                batch = new ArrayList<>(pendingQueue.subList(0, take));
                pendingQueue.subList(0, take).clear();
            } finally {
                queueLock.unlock();
            }

            flushBatch(batch);

            queueLock.lock();
            try {
                if (pendingQueue.isEmpty()) {
                    leaderActive = false;
                    return;
                }
            } finally {
                queueLock.unlock();
            }
        }
    }

    private void flushBatch(List<BatchItem> batch) {
        metrics.recordMicrobatchSize(batch.size());
        try {
            Map<BatchItem, IdempotencyOutcome<JournalEntryResponse>> results = txTemplate.execute(status -> {
                Map<BatchItem, IdempotencyOutcome<JournalEntryResponse>> outcomes = new HashMap<>();

                // 1. Collect all parent account IDs across the batch to check hot-account metadata
                Set<UUID> allRequestedAccounts = new LinkedHashSet<>();
                for (BatchItem item : batch) {
                    for (PostingLegRequest leg : item.command.request().postings()) {
                        allRequestedAccounts.add(leg.accountId());
                    }
                }
                Map<UUID, Account> metadataAccounts = accountRepository.findAccountsWithoutLock(
                        new ArrayList<>(allRequestedAccounts));

                // 2. Resolve hot-account legs to sub-shards and gather all target account IDs
                Map<BatchItem, List<PostingLegRequest>> resolvedByItem = new HashMap<>();
                Set<UUID> lockTargets = new LinkedHashSet<>();
                for (BatchItem item : batch) {
                    try {
                        List<PostingLegRequest> resolved = executor.resolveShardedLegs(
                                item.command.request().postings(), metadataAccounts);
                        resolvedByItem.put(item, resolved);
                        for (PostingLegRequest leg : resolved) {
                            lockTargets.add(leg.accountId());
                        }
                    } catch (RuntimeException ex) {
                        item.future.completeExceptionally(ex);
                    }
                }

                if (lockTargets.isEmpty()) {
                    return outcomes;
                }

                // 3. Batch idempotency lookup in ONE query + canonical UUID-ordered lock across all target accounts & shards
                List<String> batchKeys = new ArrayList<>(resolvedByItem.size());
                for (BatchItem item : resolvedByItem.keySet()) {
                    batchKeys.add(item.command.idempotencyKey());
                }
                Map<String, IdempotencyService.StoredResponse> existingIdemp =
                        idempotencyService.findExistingBatchInTransaction(batchKeys);

                Map<UUID, Account> lockedAccounts = accountRepository.lockAccountsInOrder(
                        new ArrayList<>(lockTargets));
                Map<UUID, Long> runningOffsets = new HashMap<>();
                List<PreparedEntry> preparedList = new ArrayList<>();

                for (BatchItem item : batch) {
                    List<PostingLegRequest> resolved = resolvedByItem.get(item);
                    if (resolved == null) {
                        continue;
                    }
                    try {
                        IdempotencyService.StoredResponse stored = existingIdemp.get(item.command.idempotencyKey());
                        if (stored != null) {
                            if (!stored.requestSha256().equals(item.command.requestSha256())) {
                                throw new io.ledgerpulse.exception.IdempotencyConflictException(item.command.idempotencyKey());
                            }
                            // Replay handled via single-item deserialization when duplicate key arrives in batch
                            Optional<IdempotencyOutcome<JournalEntryResponse>> replay =
                                    idempotencyService.lockAndCheckInTransaction(
                                            item.command.idempotencyKey(),
                                            item.command.requestSha256(),
                                            JournalEntryResponse.class);
                            if (replay.isPresent()) {
                                outcomes.put(item, replay.get());
                                continue;
                            }
                        }

                        PreparedEntry prepared = executor.prepareEntry(
                                item.command, resolved, lockedAccounts, runningOffsets, type());
                        preparedList.add(prepared);
                        outcomes.put(item, new IdempotencyOutcome<>(prepared.response(), 201, false));
                    } catch (RuntimeException ex) {
                        item.future.completeExceptionally(ex);
                    }
                }

                executor.persistBatchInTransaction(preparedList);
                return outcomes;
            });

            if (results != null) {
                for (var entry : results.entrySet()) {
                    BatchItem item = entry.getKey();
                    IdempotencyOutcome<JournalEntryResponse> outcome = entry.getValue();
                    if (!outcome.replayed()) {
                        metrics.recordCommitted(type());
                        idempotencyService.populateRedisCacheBestEffort(
                                item.command.idempotencyKey(),
                                item.command.requestSha256(),
                                outcome.httpStatus(),
                                outcome.body());
                    }
                    item.future.complete(outcome);
                }
            }
        } catch (Throwable t) {
            for (BatchItem item : batch) {
                if (!item.future.isDone()) {
                    item.future.completeExceptionally(t);
                }
            }
        }
    }
}
