package io.ledgerpulse.idempotency;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.config.MetricsConfig;
import io.ledgerpulse.exception.IdempotencyConflictException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    private static final String REDIS_PREFIX = "ledgerpulse:idemp:";

    public record StoredResponse(String requestSha256, int httpStatus, String responseBodyJson) {}

    public record IdempotencyOutcome<T>(T body, int httpStatus, boolean replayed) {}

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final StringRedisTemplate redisTemplate;
    private final LedgerProperties properties;
    private final MetricsConfig metrics;

    public IdempotencyService(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            Optional<StringRedisTemplate> redisTemplate,
            LedgerProperties properties,
            MetricsConfig metrics
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.redisTemplate = redisTemplate.orElse(null);
        this.properties = properties;
        this.metrics = metrics;
    }

    /**
     * Optional read-through fast-path cache check before entering DB transaction.
     * PostgreSQL remains the single authoritative source of truth.
     */
    public <T> Optional<IdempotencyOutcome<T>> checkRedisFastPath(
            String idempotencyKey,
            String requestSha256,
            Class<T> responseType
    ) {
        if (redisTemplate == null || !properties.idempotency().redisCacheEnabled()) {
            return Optional.empty();
        }
        try {
            String cached = redisTemplate.opsForValue().get(REDIS_PREFIX + idempotencyKey);
            if (cached == null) {
                return Optional.empty();
            }
            StoredResponse stored = objectMapper.readValue(cached, StoredResponse.class);
            if (!stored.requestSha256().equals(requestSha256)) {
                metrics.recordIdempotencyConflict();
                throw new IdempotencyConflictException(idempotencyKey);
            }
            metrics.recordIdempotencyReplay();
            T body = objectMapper.readValue(stored.responseBodyJson(), responseType);
            return Optional.of(new IdempotencyOutcome<>(body, stored.httpStatus(), true));
        } catch (IdempotencyConflictException e) {
            throw e;
        } catch (Exception e) {
            log.debug("Redis idempotency fast-path skipped for key={}: {}", idempotencyKey, e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * Must be called inside the active ACID ledger transaction.
     * Acquires a transaction-scoped advisory lock on the idempotency key so racing retries
     * serialize cleanly and replay the committed response without duplicate execution.
     */
    public <T> Optional<IdempotencyOutcome<T>> lockAndCheckInTransaction(
            String idempotencyKey,
            String requestSha256,
            Class<T> responseType
    ) {
        jdbcTemplate.queryForObject(
                "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))",
                Object.class,
                idempotencyKey
        );

        List<StoredResponse> rows = jdbcTemplate.query(
                "SELECT request_sha256, http_status, response_body::text AS response_body " +
                        "FROM idempotency_keys WHERE idempotency_key = ?",
                (rs, rowNum) -> new StoredResponse(
                        rs.getString("request_sha256").trim(),
                        rs.getInt("http_status"),
                        rs.getString("response_body")
                ),
                idempotencyKey
        );

        if (rows.isEmpty()) {
            return Optional.empty();
        }

        StoredResponse existing = rows.getFirst();
        if (!existing.requestSha256().equals(requestSha256)) {
            metrics.recordIdempotencyConflict();
            throw new IdempotencyConflictException(idempotencyKey);
        }

        metrics.recordIdempotencyReplay();
        try {
            T body = objectMapper.readValue(existing.responseBodyJson(), responseType);
            return Optional.of(new IdempotencyOutcome<>(body, existing.httpStatus(), true));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to deserialize stored idempotency response", e);
        }
    }

    public Map<String, StoredResponse> findExistingBatchInTransaction(List<String> keys) {
        if (keys.isEmpty()) {
            return Map.of();
        }
        return jdbcTemplate.execute((java.sql.Connection conn) -> {
            java.sql.Array sqlArray = conn.createArrayOf("varchar", keys.toArray());
            Map<String, StoredResponse> result = new java.util.HashMap<>();
            try (var ps = conn.prepareStatement(
                    "SELECT idempotency_key, request_sha256, http_status, response_body::text AS response_body " +
                            "FROM idempotency_keys WHERE idempotency_key = ANY(?)")) {
                ps.setArray(1, sqlArray);
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        result.put(rs.getString("idempotency_key"), new StoredResponse(
                                rs.getString("request_sha256").trim(),
                                rs.getInt("http_status"),
                                rs.getString("response_body")
                        ));
                    }
                }
            }
            return result;
        });
    }

    public void saveBatchInTransaction(List<Object[]> batchArgs) {
        if (batchArgs.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate(
                "INSERT INTO idempotency_keys (idempotency_key, endpoint, request_sha256, http_status, response_body, expires_at) " +
                        "VALUES (?, ?, ?, ?, ?::jsonb, ?) " +
                        "ON CONFLICT (idempotency_key) DO NOTHING",
                batchArgs
        );
    }

    public Object[] toBatchArgs(
            String idempotencyKey,
            String endpoint,
            String requestSha256,
            int httpStatus,
            Object responseBody
    ) {
        try {
            String responseJson = objectMapper.writeValueAsString(responseBody);
            Instant expiresAt = Instant.now().plus(Duration.ofHours(properties.idempotency().ttlHours()));
            return new Object[]{
                    idempotencyKey,
                    endpoint,
                    requestSha256,
                    httpStatus,
                    responseJson,
                    java.sql.Timestamp.from(expiresAt)
            };
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize idempotency response", e);
        }
    }

    public void saveInTransaction(
            String idempotencyKey,
            String endpoint,
            String requestSha256,
            int httpStatus,
            Object responseBody
    ) {
        try {
            String responseJson = objectMapper.writeValueAsString(responseBody);
            Instant expiresAt = Instant.now().plus(Duration.ofHours(properties.idempotency().ttlHours()));
            jdbcTemplate.update(
                    "INSERT INTO idempotency_keys (idempotency_key, endpoint, request_sha256, http_status, response_body, expires_at) " +
                            "VALUES (?, ?, ?, ?, ?::jsonb, ?) " +
                            "ON CONFLICT (idempotency_key) DO NOTHING",
                    idempotencyKey,
                    endpoint,
                    requestSha256,
                    httpStatus,
                    responseJson,
                    java.sql.Timestamp.from(expiresAt)
            );
        } catch (Exception e) {
            throw new IllegalStateException("Failed to persist idempotency key", e);
        }
    }

    public void populateRedisCacheBestEffort(
            String idempotencyKey,
            String requestSha256,
            int httpStatus,
            Object responseBody
    ) {
        if (redisTemplate == null || !properties.idempotency().redisCacheEnabled()) {
            return;
        }
        try {
            String responseJson = objectMapper.writeValueAsString(responseBody);
            String payload = objectMapper.writeValueAsString(new StoredResponse(requestSha256, httpStatus, responseJson));
            redisTemplate.opsForValue().set(
                    REDIS_PREFIX + idempotencyKey,
                    payload,
                    Duration.ofHours(properties.idempotency().ttlHours())
            );
        } catch (Exception e) {
            log.debug("Best-effort Redis idempotency cache write failed for key={}: {}", idempotencyKey, e.getMessage());
        }
    }
}
