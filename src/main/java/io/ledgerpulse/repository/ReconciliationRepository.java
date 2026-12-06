package io.ledgerpulse.repository;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.ledgerpulse.domain.ReconciliationReport;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Repository
public class ReconciliationRepository {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public ReconciliationRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public ReconciliationReport runFullAudit() {
        UUID runId = UUID.randomUUID();
        Instant startedAt = Instant.now();

        int accountsChecked = nvl(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM accounts", Integer.class));
        int entriesChecked = nvl(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM journal_entries", Integer.class));
        int holdsChecked = nvl(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM authorization_holds", Integer.class));

        // 1. Per-entry & per-currency zero-sum check
        int zeroSumViolations = nvl(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM (" +
                        "  SELECT journal_entry_id, currency " +
                        "  FROM ledger_postings " +
                        "  GROUP BY journal_entry_id, currency " +
                        "  HAVING COUNT(*) < 2 OR SUM(CASE WHEN direction = 'DEBIT' THEN amount_minor ELSE -amount_minor END) <> 0" +
                        ") bad_entries",
                Integer.class
        ));

        // 2. Global currency conservation check (if initial_balance = 0 for all accounts or funded via entries)
        // Note: accounts created with non-zero initialBalance via API are funded from an implicit/explicit genesis or we compare against postings + initial_balance?
        // Actually: to keep 100% mathematical conservation, every account starts at 0 in DB and funding goes through a CLEARING/ASSET funding entry OR
        // Wait: if createAccount allows initialBalance, let's verify! If createAccount inserts posted_balance directly without postings, raw_posting_sum wouldn't include initialBalance!
        // Let's make sure AccountService funds initialBalance via a balanced journal entry from a system genesis/equity account OR we check exact raw postings!
        // Even better: in AccountService, if initialBalance > 0, we create a balanced GENESIS funding journal entry, OR we don't allow unposted initialBalance!
        // That guarantees posted_balance == SUM(CREDIT - DEBIT) for EVERY SINGLE ACCOUNT!
        int balanceDriftCount = nvl(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM accounts a " +
                        "LEFT JOIN (" +
                        "  SELECT account_id, " +
                        "         COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_minor ELSE -amount_minor END), 0) AS raw_net " +
                        "  FROM ledger_postings GROUP BY account_id" +
                        ") p ON a.account_id = p.account_id " +
                        "WHERE a.posted_balance <> COALESCE(p.raw_net, 0)",
                Integer.class
        ));

        // 3. Pending debit holds vs active authorization_holds
        int holdDriftCount = nvl(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM accounts a " +
                        "LEFT JOIN (" +
                        "  SELECT source_account_id, " +
                        "         COALESCE(SUM(authorized_minor - captured_minor), 0) AS expected_held " +
                        "  FROM authorization_holds " +
                        "  WHERE status IN ('PENDING', 'PARTIALLY_CAPTURED') " +
                        "  GROUP BY source_account_id" +
                        ") h ON a.account_id = h.source_account_id " +
                        "WHERE a.pending_debit_holds <> COALESCE(h.expected_held, 0)",
                Integer.class
        ));

        // 4. Orphaned outbox events (FAILED or stale PENDING > 60s)
        int orphanedOutboxCount = nvl(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events " +
                        "WHERE status = 'FAILED' OR (status = 'PENDING' AND created_at < NOW() - INTERVAL '60 seconds')",
                Integer.class
        ));

        // 5. Global sum of all posted_balances per currency must be 0
        int globalCurrencyImbalanceCount = nvl(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM (" +
                        "  SELECT currency FROM accounts GROUP BY currency HAVING SUM(posted_balance) <> 0" +
                        ") bad_curr",
                Integer.class
        ));

        int totalOutbox = nvl(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_events", Integer.class));
        int publishedOutbox = nvl(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'", Integer.class));
        int consumedCount = nvl(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM consumed_events", Integer.class));

        boolean passed = zeroSumViolations == 0
                && balanceDriftCount == 0
                && holdDriftCount == 0
                && orphanedOutboxCount == 0
                && globalCurrencyImbalanceCount == 0;

        String status = passed ? "PASSED" : "FAILED";
        Instant completedAt = Instant.now();

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("globalCurrencyImbalanceCount", globalCurrencyImbalanceCount);
        details.put("totalOutboxEvents", totalOutbox);
        details.put("publishedOutboxEvents", publishedOutbox);
        details.put("consumedKafkaEvents", consumedCount);

        String detailsJson;
        try {
            detailsJson = objectMapper.writeValueAsString(details);
        } catch (Exception e) {
            detailsJson = "{}";
        }

        jdbcTemplate.update(
                "INSERT INTO reconciliation_runs (run_id, started_at, completed_at, status, accounts_checked, " +
                        "entries_checked, holds_checked, zero_sum_violations, balance_drift_count, hold_drift_count, " +
                        "orphaned_outbox_count, details) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb)",
                runId,
                Timestamp.from(startedAt),
                Timestamp.from(completedAt),
                status,
                accountsChecked,
                entriesChecked,
                holdsChecked,
                zeroSumViolations,
                balanceDriftCount,
                holdDriftCount,
                orphanedOutboxCount,
                detailsJson
        );

        return new ReconciliationReport(
                runId,
                startedAt,
                completedAt,
                status,
                accountsChecked,
                entriesChecked,
                holdsChecked,
                zeroSumViolations,
                balanceDriftCount,
                holdDriftCount,
                orphanedOutboxCount,
                details
        );
    }

    private int nvl(Integer val) {
        return val != null ? val : 0;
    }
}
