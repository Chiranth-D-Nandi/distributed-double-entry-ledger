package io.ledgerpulse.repository;

import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.domain.JournalEntry;
import io.ledgerpulse.domain.LedgerPosting;
import io.ledgerpulse.domain.PostingDirection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JournalRepository {

    private static final RowMapper<LedgerPosting> POSTING_ROW_MAPPER = (rs, rowNum) -> new LedgerPosting(
            UUID.fromString(rs.getString("posting_id")),
            UUID.fromString(rs.getString("journal_entry_id")),
            UUID.fromString(rs.getString("account_id")),
            rs.getString("currency").trim(),
            PostingDirection.valueOf(rs.getString("direction")),
            rs.getLong("amount_minor"),
            rs.getTimestamp("created_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;

    public JournalRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insertJournalEntriesBatch(List<JournalEntry> entries) {
        List<Object[]> args = new ArrayList<>(entries.size());
        for (JournalEntry e : entries) {
            args.add(new Object[]{
                    e.journalEntryId(),
                    e.idempotencyKey(),
                    e.entryType().name(),
                    e.status(),
                    e.referenceId(),
                    e.strategyUsed(),
                    e.reversedEntryId(),
                    e.metadataJson() != null ? e.metadataJson() : "{}",
                    Timestamp.from(e.createdAt())
            });
        }
        jdbcTemplate.batchUpdate(
                "INSERT INTO journal_entries (journal_entry_id, idempotency_key, entry_type, status, reference_id, " +
                        "strategy_used, reversed_entry_id, metadata, created_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)",
                args
        );
    }

    public void insertPostingsBatch(List<LedgerPosting> postings) {
        List<Object[]> args = new ArrayList<>(postings.size());
        for (LedgerPosting p : postings) {
            args.add(new Object[]{
                    p.postingId(),
                    p.journalEntryId(),
                    p.accountId(),
                    p.currency(),
                    p.direction().name(),
                    p.amountMinor(),
                    Timestamp.from(p.createdAt())
            });
        }
        jdbcTemplate.batchUpdate(
                "INSERT INTO ledger_postings (posting_id, journal_entry_id, account_id, currency, direction, amount_minor, created_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                args
        );
    }

    public Optional<JournalEntry> findById(UUID journalEntryId) {
        List<JournalEntry> entries = jdbcTemplate.query(
                "SELECT journal_entry_id, idempotency_key, entry_type, status, reference_id, strategy_used, " +
                        "reversed_entry_id, metadata::text AS metadata_text, created_at " +
                        "FROM journal_entries WHERE journal_entry_id = ?",
                (rs, rowNum) -> {
                    UUID id = UUID.fromString(rs.getString("journal_entry_id"));
                    List<LedgerPosting> postings = findPostingsByEntryId(id);
                    String rev = rs.getString("reversed_entry_id");
                    return new JournalEntry(
                            id,
                            rs.getString("idempotency_key"),
                            EntryType.valueOf(rs.getString("entry_type")),
                            rs.getString("status"),
                            rs.getString("reference_id"),
                            rs.getString("strategy_used"),
                            rev != null ? UUID.fromString(rev) : null,
                            rs.getString("metadata_text"),
                            rs.getTimestamp("created_at").toInstant(),
                            postings
                    );
                },
                journalEntryId
        );
        return entries.isEmpty() ? Optional.empty() : Optional.of(entries.getFirst());
    }

    public List<LedgerPosting> findPostingsByEntryId(UUID journalEntryId) {
        return jdbcTemplate.query(
                "SELECT * FROM ledger_postings WHERE journal_entry_id = ? ORDER BY posting_id",
                POSTING_ROW_MAPPER,
                journalEntryId
        );
    }

    public boolean isAlreadyReversed(UUID journalEntryId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM journal_entries WHERE reversed_entry_id = ?",
                Integer.class,
                journalEntryId
        );
        return count != null && count > 0;
    }

    public List<LedgerPosting> findPostingsByAccount(UUID accountId, int limit, int offset) {
        return jdbcTemplate.query(
                "SELECT lp.* FROM ledger_postings lp " +
                        "JOIN accounts a ON lp.account_id = a.account_id " +
                        "WHERE a.account_id = ? OR a.parent_account_id = ? " +
                        "ORDER BY lp.created_at DESC, lp.posting_id DESC " +
                        "LIMIT ? OFFSET ?",
                POSTING_ROW_MAPPER,
                accountId, accountId, limit, offset
        );
    }
}
