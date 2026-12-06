package io.ledgerpulse.service;

import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.domain.JournalEntry;
import io.ledgerpulse.domain.LedgerPosting;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.repository.AccountRepository;
import io.ledgerpulse.repository.AccountRepository.BalanceDelta;
import io.ledgerpulse.repository.JournalRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Periodically rolls up non-zero hot-account sub-shard balances into their parent account
 * using balanced double-entry ROLLUP postings, keeping shard balances lean and auditable.
 */
@Service
public class ShardRollupService {

    private static final Logger log = LoggerFactory.getLogger(ShardRollupService.class);

    private final TransactionTemplate txTemplate;
    private final AccountRepository accountRepository;
    private final JournalRepository journalRepository;
    private final LedgerProperties properties;

    public ShardRollupService(
            PlatformTransactionManager txManager,
            AccountRepository accountRepository,
            JournalRepository journalRepository,
            LedgerProperties properties
    ) {
        this.txTemplate = new TransactionTemplate(txManager);
        this.accountRepository = accountRepository;
        this.journalRepository = journalRepository;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${ledger.rollup.interval-ms:5000}")
    public int rollupShards() {
        if (!properties.rollup().enabled()) {
            return 0;
        }
        List<Account> nonZeroShards = accountRepository.findNonZeroShards();
        int rolledUp = 0;
        for (Account shard : nonZeroShards) {
            if (shard.parentAccountId() == null) {
                continue;
            }
            Boolean done = txTemplate.execute(status -> {
                Map<UUID, Account> locked = accountRepository.lockAccountsInOrder(
                        List.of(shard.accountId(), shard.parentAccountId()));
                Account lockedShard = locked.get(shard.accountId());
                if (lockedShard == null || lockedShard.postedBalance() == 0) {
                    return false;
                }
                long bal = lockedShard.postedBalance();
                long absAmount = Math.abs(bal);
                PostingDirection shardDir = bal > 0 ? PostingDirection.DEBIT : PostingDirection.CREDIT;
                PostingDirection parentDir = shardDir.opposite();

                Instant now = Instant.now();
                UUID entryId = UUID.randomUUID();
                List<LedgerPosting> postings = List.of(
                        new LedgerPosting(UUID.randomUUID(), entryId, lockedShard.accountId(),
                                lockedShard.currency(), shardDir, absAmount, now),
                        new LedgerPosting(UUID.randomUUID(), entryId, shard.parentAccountId(),
                                lockedShard.currency(), parentDir, absAmount, now)
                );
                JournalEntry entry = new JournalEntry(
                        entryId,
                        "rollup-" + entryId,
                        EntryType.ROLLUP,
                        "COMMITTED",
                        "SHARD_ROLLUP:" + lockedShard.accountId(),
                        ConcurrencyStrategyType.SHARDED_MICROBATCH.name(),
                        null,
                        "{}",
                        now,
                        postings
                );
                journalRepository.insertJournalEntriesBatch(List.of(entry));
                journalRepository.insertPostingsBatch(postings);
                accountRepository.applyBalanceDeltasBatch(Map.of(
                        lockedShard.accountId(), new BalanceDelta(-bal, 0L, 0L),
                        shard.parentAccountId(), new BalanceDelta(bal, 0L, 0L)
                ));
                return true;
            });
            if (Boolean.TRUE.equals(done)) {
                rolledUp++;
            }
        }
        if (rolledUp > 0) {
            log.debug("Rolled up {} hot-account shards into parent accounts", rolledUp);
        }
        return rolledUp;
    }
}
