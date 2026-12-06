package io.ledgerpulse.repository;

import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.AccountType;
import io.ledgerpulse.exception.AccountNotFoundException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Array;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class AccountRepository {

    public record BalanceDelta(long postedDelta, long pendingDebitDelta, long pendingCreditDelta) {}

    private static final RowMapper<Account> ACCOUNT_ROW_MAPPER = (rs, rowNum) -> new Account(
            UUID.fromString(rs.getString("account_id")),
            rs.getString("external_code"),
            AccountType.valueOf(rs.getString("account_type")),
            rs.getString("currency").trim(),
            rs.getBoolean("allow_negative_balance"),
            rs.getBoolean("is_hot_account"),
            rs.getInt("shard_count"),
            rs.getString("parent_account_id") != null ? UUID.fromString(rs.getString("parent_account_id")) : null,
            rs.getLong("posted_balance"),
            rs.getLong("pending_debit_holds"),
            rs.getLong("pending_credit_holds"),
            rs.getLong("version"),
            rs.getTimestamp("created_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;

    public AccountRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public Account createAccount(
            UUID accountId,
            String externalCode,
            AccountType accountType,
            String currency,
            boolean allowNegativeBalance,
            boolean isHotAccount,
            int shardCount,
            long initialBalance
    ) {
        int effectiveShards = isHotAccount ? Math.max(shardCount, 16) : 0;
        jdbcTemplate.update(
                "INSERT INTO accounts (account_id, external_code, account_type, currency, allow_negative_balance, " +
                        "is_hot_account, shard_count, parent_account_id, posted_balance) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)",
                accountId, externalCode, accountType.name(), currency, allowNegativeBalance,
                isHotAccount, effectiveShards, initialBalance
        );

        if (isHotAccount && effectiveShards > 0) {
            List<Object[]> batchArgs = new ArrayList<>(effectiveShards);
            for (int i = 0; i < effectiveShards; i++) {
                batchArgs.add(new Object[]{
                        UUID.randomUUID(),
                        externalCode + "::shard-" + i,
                        accountType.name(),
                        currency,
                        allowNegativeBalance,
                        accountId
                });
            }
            jdbcTemplate.batchUpdate(
                    "INSERT INTO accounts (account_id, external_code, account_type, currency, allow_negative_balance, " +
                            "is_hot_account, shard_count, parent_account_id, posted_balance) " +
                            "VALUES (?, ?, ?, ?, ?, FALSE, 0, ?, 0)",
                    batchArgs
            );
        }

        return findById(accountId).orElseThrow(() -> new AccountNotFoundException(accountId));
    }

    public Optional<Account> findById(UUID accountId) {
        List<Account> rows = jdbcTemplate.query(
                "SELECT * FROM accounts WHERE account_id = ?",
                ACCOUNT_ROW_MAPPER,
                accountId
        );
        if (rows.isEmpty()) {
            return Optional.empty();
        }
        Account parent = rows.getFirst();
        if (!parent.isHotAccount()) {
            return Optional.of(parent);
        }

        // Aggregate parent + all child shards for hot-account balance visibility
        return Optional.ofNullable(jdbcTemplate.queryForObject(
                "SELECT " +
                        "COALESCE(SUM(posted_balance), 0) AS total_posted, " +
                        "COALESCE(SUM(pending_debit_holds), 0) AS total_pending_debit, " +
                        "COALESCE(SUM(pending_credit_holds), 0) AS total_pending_credit " +
                        "FROM accounts WHERE account_id = ? OR parent_account_id = ?",
                (rs, rowNum) -> new Account(
                        parent.accountId(),
                        parent.externalCode(),
                        parent.accountType(),
                        parent.currency(),
                        parent.allowNegativeBalance(),
                        parent.isHotAccount(),
                        parent.shardCount(),
                        parent.parentAccountId(),
                        rs.getLong("total_posted"),
                        rs.getLong("total_pending_debit"),
                        rs.getLong("total_pending_credit"),
                        parent.version(),
                        parent.createdAt()
                ),
                accountId, accountId
        ));
    }

    public List<UUID> findShardIds(UUID parentAccountId) {
        return jdbcTemplate.queryForList(
                "SELECT account_id FROM accounts WHERE parent_account_id = ? ORDER BY account_id",
                UUID.class,
                parentAccountId
        );
    }

    /**
     * Canonical deterministic lock ordering by UUID::compareTo.
     * Mathematically eliminates circular wait (SQLSTATE 40P01 deadlocks).
     */
    public Map<UUID, Account> lockAccountsInOrder(List<UUID> accountIds) {
        List<UUID> sortedIds = accountIds.stream()
                .distinct()
                .sorted(UUID::compareTo)
                .toList();

        List<Account> locked = jdbcTemplate.execute((Connection conn) -> {
            Array sqlArray = conn.createArrayOf("uuid", sortedIds.toArray());
            try (var ps = conn.prepareStatement(
                    "SELECT * FROM accounts WHERE account_id = ANY(?) ORDER BY account_id FOR UPDATE")) {
                ps.setArray(1, sqlArray);
                try (var rs = ps.executeQuery()) {
                    List<Account> result = new ArrayList<>();
                    int idx = 0;
                    while (rs.next()) {
                        result.add(ACCOUNT_ROW_MAPPER.mapRow(rs, idx++));
                    }
                    return result;
                }
            }
        });

        Map<UUID, Account> map = new LinkedHashMap<>();
        if (locked != null) {
            for (Account acc : locked) {
                map.put(acc.accountId(), acc);
            }
        }
        return map;
    }

    public Map<UUID, Account> findAccountsWithoutLock(List<UUID> accountIds) {
        List<UUID> sortedIds = accountIds.stream()
                .distinct()
                .sorted(UUID::compareTo)
                .toList();

        List<Account> found = jdbcTemplate.execute((Connection conn) -> {
            Array sqlArray = conn.createArrayOf("uuid", sortedIds.toArray());
            try (var ps = conn.prepareStatement(
                    "SELECT * FROM accounts WHERE account_id = ANY(?) ORDER BY account_id")) {
                ps.setArray(1, sqlArray);
                try (var rs = ps.executeQuery()) {
                    List<Account> result = new ArrayList<>();
                    int idx = 0;
                    while (rs.next()) {
                        result.add(ACCOUNT_ROW_MAPPER.mapRow(rs, idx++));
                    }
                    return result;
                }
            }
        });

        Map<UUID, Account> map = new LinkedHashMap<>();
        if (found != null) {
            for (Account acc : found) {
                map.put(acc.accountId(), acc);
            }
        }
        return map;
    }

    public void applyBalanceDeltasBatch(Map<UUID, BalanceDelta> deltas) {
        List<Map.Entry<UUID, BalanceDelta>> ordered = deltas.entrySet().stream()
                .sorted(Map.Entry.comparingByKey(UUID::compareTo))
                .toList();

        List<Object[]> args = new ArrayList<>(ordered.size());
        for (var entry : ordered) {
            BalanceDelta d = entry.getValue();
            args.add(new Object[]{
                    d.postedDelta(),
                    d.pendingDebitDelta(),
                    d.pendingCreditDelta(),
                    entry.getKey()
            });
        }

        jdbcTemplate.batchUpdate(
                "UPDATE accounts " +
                        "SET posted_balance = posted_balance + ?, " +
                        "    pending_debit_holds = pending_debit_holds + ?, " +
                        "    pending_credit_holds = pending_credit_holds + ?, " +
                        "    version = version + 1 " +
                        "WHERE account_id = ?",
                args
        );
    }

    public List<Account> findNonZeroShards() {
        return jdbcTemplate.query(
                "SELECT * FROM accounts WHERE parent_account_id IS NOT NULL AND posted_balance <> 0 ORDER BY parent_account_id, account_id",
                ACCOUNT_ROW_MAPPER
        );
    }
}
