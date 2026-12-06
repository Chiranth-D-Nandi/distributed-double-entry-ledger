package io.ledgerpulse.repository;

import io.ledgerpulse.domain.AuthorizationHold;
import io.ledgerpulse.domain.HoldStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class HoldRepository {

    private static final RowMapper<AuthorizationHold> HOLD_ROW_MAPPER = (rs, rowNum) -> new AuthorizationHold(
            UUID.fromString(rs.getString("hold_id")),
            rs.getString("idempotency_key"),
            UUID.fromString(rs.getString("source_account_id")),
            UUID.fromString(rs.getString("destination_account_id")),
            rs.getString("currency").trim(),
            rs.getLong("authorized_minor"),
            rs.getLong("captured_minor"),
            HoldStatus.valueOf(rs.getString("status")),
            rs.getTimestamp("expires_at").toInstant(),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;

    public HoldRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insertHold(AuthorizationHold hold) {
        jdbcTemplate.update(
                "INSERT INTO authorization_holds (hold_id, idempotency_key, source_account_id, destination_account_id, " +
                        "currency, authorized_minor, captured_minor, status, expires_at, created_at, updated_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                hold.holdId(),
                hold.idempotencyKey(),
                hold.sourceAccountId(),
                hold.destinationAccountId(),
                hold.currency(),
                hold.authorizedMinor(),
                hold.capturedMinor(),
                hold.status().name(),
                Timestamp.from(hold.expiresAt()),
                Timestamp.from(hold.createdAt()),
                Timestamp.from(hold.updatedAt())
        );
    }

    public Optional<AuthorizationHold> lockById(UUID holdId) {
        List<AuthorizationHold> rows = jdbcTemplate.query(
                "SELECT * FROM authorization_holds WHERE hold_id = ? FOR UPDATE",
                HOLD_ROW_MAPPER,
                holdId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public Optional<AuthorizationHold> findById(UUID holdId) {
        List<AuthorizationHold> rows = jdbcTemplate.query(
                "SELECT * FROM authorization_holds WHERE hold_id = ?",
                HOLD_ROW_MAPPER,
                holdId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public void updateHoldState(UUID holdId, long capturedMinor, HoldStatus status, Instant updatedAt) {
        jdbcTemplate.update(
                "UPDATE authorization_holds SET captured_minor = ?, status = ?, updated_at = ? WHERE hold_id = ?",
                capturedMinor, status.name(), Timestamp.from(updatedAt), holdId
        );
    }

    public List<AuthorizationHold> lockExpiredPendingHolds(int limit) {
        return jdbcTemplate.query(
                "SELECT * FROM authorization_holds " +
                        "WHERE status IN ('PENDING', 'PARTIALLY_CAPTURED') AND expires_at <= NOW() " +
                        "ORDER BY expires_at ASC " +
                        "LIMIT ? FOR UPDATE SKIP LOCKED",
                HOLD_ROW_MAPPER,
                limit
        );
    }
}
