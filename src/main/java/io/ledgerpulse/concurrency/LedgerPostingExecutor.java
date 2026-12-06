package io.ledgerpulse.concurrency;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.concurrency.ClearingConcurrencyStrategy.PostingCommand;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.JournalEntry;
import io.ledgerpulse.domain.LedgerPosting;
import io.ledgerpulse.domain.OutboxEvent;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.exception.AccountNotFoundException;
import io.ledgerpulse.exception.CurrencyMismatchException;
import io.ledgerpulse.exception.InsufficientFundsException;
import io.ledgerpulse.exception.UnbalancedEntryException;
import io.ledgerpulse.idempotency.IdempotencyService;
import io.ledgerpulse.repository.AccountRepository;
import io.ledgerpulse.repository.AccountRepository.BalanceDelta;
import io.ledgerpulse.repository.JournalRepository;
import io.ledgerpulse.repository.OutboxRepository;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class LedgerPostingExecutor {

    private final AccountRepository accountRepository;
    private final JournalRepository journalRepository;
    private final OutboxRepository outboxRepository;
    private final IdempotencyService idempotencyService;
    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<UUID, List<UUID>> shardCache = new ConcurrentHashMap<>();

    public LedgerPostingExecutor(
            AccountRepository accountRepository,
            JournalRepository journalRepository,
            OutboxRepository outboxRepository,
            IdempotencyService idempotencyService,
            ObjectMapper objectMapper
    ) {
        this.accountRepository = accountRepository;
        this.journalRepository = journalRepository;
        this.outboxRepository = outboxRepository;
        this.idempotencyService = idempotencyService;
        this.objectMapper = objectMapper;
    }

    public void validateBalanced(List<PostingLegRequest> postings) {
        if (postings == null || postings.size() < 2) {
            throw new UnbalancedEntryException("Journal entry must have at least 2 posting legs.");
        }
        Map<String, Long> netByCurrency = new HashMap<>();
        for (PostingLegRequest leg : postings) {
            long signed = leg.direction() == PostingDirection.DEBIT ? leg.amountMinor() : -leg.amountMinor();
            netByCurrency.merge(leg.currency(), signed, Long::sum);
        }
        for (var entry : netByCurrency.entrySet()) {
            if (entry.getValue() != 0L) {
                throw new UnbalancedEntryException(
                        "Double-entry zero-sum violated for currency " + entry.getKey() + ": net=" + entry.getValue());
            }
        }
    }

    public List<UUID> collectDistinctAccountIds(List<PostingLegRequest> postings) {
        return postings.stream().map(PostingLegRequest::accountId).distinct().toList();
    }

    /**
     * Resolves hot-account postings to child sub-shards when sharding is enabled.
     * Routes CREDITs (and allowNegativeBalance accounts) across K child shards to eliminate
     * single-row lock contention on hot merchant/clearing/fee accounts.
     */
    public List<PostingLegRequest> resolveShardedLegs(
            List<PostingLegRequest> originalLegs,
            Map<UUID, Account> parentAccounts
    ) {
        List<PostingLegRequest> resolved = new ArrayList<>(originalLegs.size());
        for (PostingLegRequest leg : originalLegs) {
            Account acc = parentAccounts.get(leg.accountId());
            if (acc == null) {
                throw new AccountNotFoundException(leg.accountId());
            }
            if (acc.isHotAccount() && acc.shardCount() > 0
                    && (leg.direction() == PostingDirection.CREDIT || acc.allowNegativeBalance())) {
                List<UUID> shards = shardCache.computeIfAbsent(acc.accountId(), accountRepository::findShardIds);
                if (!shards.isEmpty()) {
                    UUID chosenShard = shards.get(ThreadLocalRandom.current().nextInt(shards.size()));
                    resolved.add(new PostingLegRequest(chosenShard, leg.currency(), leg.direction(), leg.amountMinor()));
                    continue;
                }
            }
            resolved.add(leg);
        }
        return resolved;
    }

    public PreparedEntry prepareEntry(
            PostingCommand cmd,
            List<PostingLegRequest> resolvedLegs,
            Map<UUID, Account> accounts,
            Map<UUID, Long> runningBalanceOffsets,
            ConcurrencyStrategyType strategy
    ) {
        UUID entryId = UUID.randomUUID();
        Instant now = Instant.now();

        Map<UUID, Long> entryDeltas = new LinkedHashMap<>();
        List<LedgerPosting> postings = new ArrayList<>(resolvedLegs.size());

        for (PostingLegRequest leg : resolvedLegs) {
            Account acc = accounts.get(leg.accountId());
            if (acc == null) {
                throw new AccountNotFoundException(leg.accountId());
            }
            if (!acc.currency().equals(leg.currency())) {
                throw new CurrencyMismatchException(
                        "Account " + acc.accountId() + " currency is " + acc.currency() + ", got " + leg.currency());
            }
            long delta = leg.direction() == PostingDirection.CREDIT ? leg.amountMinor() : -leg.amountMinor();
            entryDeltas.merge(acc.accountId(), delta, Long::sum);
            postings.add(new LedgerPosting(
                    UUID.randomUUID(),
                    entryId,
                    acc.accountId(),
                    leg.currency(),
                    leg.direction(),
                    leg.amountMinor(),
                    now
            ));
        }

        // Verify overdraft constraints against current + in-batch running balance
        for (var e : entryDeltas.entrySet()) {
            Account acc = accounts.get(e.getKey());
            long priorOffset = runningBalanceOffsets.getOrDefault(acc.accountId(), 0L);
            long projectedBalance = acc.postedBalance() + priorOffset + e.getValue();
            if (!acc.allowNegativeBalance() && (projectedBalance - acc.pendingDebitHolds()) < 0) {
                throw new InsufficientFundsException(
                        acc.accountId(),
                        acc.postedBalance() + priorOffset - acc.pendingDebitHolds(),
                        -e.getValue()
                );
            }
        }

        // Commit offsets into running map
        for (var e : entryDeltas.entrySet()) {
            runningBalanceOffsets.merge(e.getKey(), e.getValue(), Long::sum);
        }

        String metadataJson;
        try {
            metadataJson = cmd.request().metadata() != null
                    ? objectMapper.writeValueAsString(cmd.request().metadata())
                    : "{}";
        } catch (Exception ex) {
            metadataJson = "{}";
        }

        JournalEntry entry = new JournalEntry(
                entryId,
                cmd.idempotencyKey(),
                cmd.entryType(),
                "COMMITTED",
                cmd.request().referenceId(),
                strategy.name(),
                cmd.reversedEntryId(),
                metadataJson,
                now,
                postings
        );

        JournalEntryResponse response = JournalEntryResponse.from(entry);
        String outboxPayload;
        try {
            outboxPayload = objectMapper.writeValueAsString(response);
        } catch (Exception ex) {
            outboxPayload = "{}";
        }

        OutboxEvent outbox = new OutboxEvent(
                UUID.randomUUID(),
                "JOURNAL_ENTRY",
                entryId,
                "JOURNAL_ENTRY_" + cmd.entryType().name(),
                entryId.toString(),
                outboxPayload,
                "PENDING",
                0,
                now,
                now,
                null
        );

        return new PreparedEntry(cmd, entry, postings, outbox, response, entryDeltas);
    }

    public void persistBatchInTransaction(List<PreparedEntry> preparedList) {
        if (preparedList.isEmpty()) {
            return;
        }
        List<JournalEntry> entries = new ArrayList<>(preparedList.size());
        List<LedgerPosting> allPostings = new ArrayList<>();
        List<OutboxEvent> allOutbox = new ArrayList<>(preparedList.size());
        Map<UUID, BalanceDelta> aggregatedDeltas = new LinkedHashMap<>();

        for (PreparedEntry p : preparedList) {
            entries.add(p.entry());
            allPostings.addAll(p.postings());
            allOutbox.add(p.outbox());
            for (var d : p.accountDeltas().entrySet()) {
                aggregatedDeltas.merge(
                        d.getKey(),
                        new BalanceDelta(d.getValue(), 0L, 0L),
                        (a, b) -> new BalanceDelta(a.postedDelta() + b.postedDelta(), 0L, 0L)
                );
            }
        }

        journalRepository.insertJournalEntriesBatch(entries);
        journalRepository.insertPostingsBatch(allPostings);
        accountRepository.applyBalanceDeltasBatch(aggregatedDeltas);
        outboxRepository.insertEventsBatch(allOutbox);

        List<Object[]> idempArgs = new ArrayList<>(preparedList.size());
        for (PreparedEntry p : preparedList) {
            idempArgs.add(idempotencyService.toBatchArgs(
                    p.cmd().idempotencyKey(),
                    p.cmd().endpoint(),
                    p.cmd().requestSha256(),
                    201,
                    p.response()
            ));
        }
        idempotencyService.saveBatchInTransaction(idempArgs);
    }

    public record PreparedEntry(
            PostingCommand cmd,
            JournalEntry entry,
            List<LedgerPosting> postings,
            OutboxEvent outbox,
            JournalEntryResponse response,
            Map<UUID, Long> accountDeltas
    ) {}
}
