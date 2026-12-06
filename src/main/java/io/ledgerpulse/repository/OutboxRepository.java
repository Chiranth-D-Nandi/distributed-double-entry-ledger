package io.ledgerpulse.repository;

import io.ledgerpulse.domain.OutboxEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Array;
import java.sql.Connection;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Repository
public class OutboxRepository {

    private static final RowMapper<OutboxEvent> OUTBOX_ROW_MAPPER = (rs, rowNum) -> new OutboxEvent(
            UUID.fromString(rs.getString("event_id")),
            rs.getString("aggregate_type"),
            UUID.fromString(rs.getString("aggregate_id")),
            rs.getString("event_type"),
            rs.getString("partition_key"),
            rs.getString("payload_text"),
            rs.getString("status"),
            rs.getInt("retry_count"),
            rs.getTimestamp("next_attempt_at").toInstant(),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("published_at") != null ? rs.getTimestamp("published_at").toInstant() : null
    );

    private final JdbcTemplate jdbcTemplate;

    public OutboxRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insertEventsBatch(List<OutboxEvent> events) {
        List<Object[]> args = new ArrayList<>(events.size());
        for (OutboxEvent e : events) {
            args.add(new Object[]{
                    e.eventId(),
                    e.aggregateType(),
                    e.aggregateId(),
                    e.eventType(),
                    e.partitionKey(),
                    e.payloadJson(),
                    e.status(),
                    e.retryCount(),
                    Timestamp.from(e.nextAttemptAt()),
                    Timestamp.from(e.createdAt())
            });
        }
        jdbcTemplate.batchUpdate(
                "INSERT INTO outbox_events (event_id, aggregate_type, aggregate_id, event_type, partition_key, " +
                        "payload, status, retry_count, next_attempt_at, created_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?)",
                args
        );
    }

    public List<OutboxEvent> pollPendingForUpdate(int limit) {
        return jdbcTemplate.query(
                "SELECT event_id, aggregate_type, aggregate_id, event_type, partition_key, " +
                        "payload::text AS payload_text, status, retry_count, next_attempt_at, created_at, published_at " +
                        "FROM outbox_events " +
                        "WHERE status = 'PENDING' AND next_attempt_at <= NOW() " +
                        "ORDER BY created_at ASC " +
                        "LIMIT ? FOR UPDATE SKIP LOCKED",
                OUTBOX_ROW_MAPPER,
                limit
        );
    }

    public void markPublished(List<UUID> eventIds) {
        if (eventIds.isEmpty()) {
            return;
        }
        jdbcTemplate.execute((Connection conn) -> {
            Array sqlArray = conn.createArrayOf("uuid", eventIds.toArray());
            try (var ps = conn.prepareStatement(
                    "UPDATE outbox_events SET status = 'PUBLISHED', published_at = NOW() WHERE event_id = ANY(?)")) {
                ps.setArray(1, sqlArray);
                return ps.executeUpdate();
            }
        });
    }

    public void markRetryOrDeadLetter(UUID eventId, int newRetryCount, Instant nextAttemptAt, boolean deadLetter) {
        jdbcTemplate.update(
                "UPDATE outbox_events SET retry_count = ?, next_attempt_at = ?, status = ? WHERE event_id = ?",
                newRetryCount,
                Timestamp.from(nextAttemptAt),
                deadLetter ? "FAILED" : "PENDING",
                eventId
        );
    }

    public double computeOldestPendingLagSeconds() {
        Double lag = jdbcTemplate.queryForObject(
                "SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0) " +
                        "FROM outbox_events WHERE status = 'PENDING'",
                Double.class
        );
        return lag != null ? Math.max(0.0, lag) : 0.0;
    }
}
