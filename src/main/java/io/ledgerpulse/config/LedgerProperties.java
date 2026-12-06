package io.ledgerpulse.config;

import io.ledgerpulse.domain.ConcurrencyStrategyType;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ledger")
public record LedgerProperties(
        Concurrency concurrency,
        Outbox outbox,
        Holds holds,
        Rollup rollup,
        Idempotency idempotency
) {
    public record Concurrency(
            ConcurrencyStrategyType strategy,
            int ssiMaxRetries,
            long ssiBaseBackoffMs,
            long ssiMaxBackoffMs,
            long microbatchWindowMs,
            int microbatchMaxSize
    ) {}

    public record Outbox(
            boolean enabled,
            String topic,
            long pollIntervalMs,
            int batchSize,
            int maxRetries
    ) {}

    public record Holds(
            long expirySweepIntervalMs,
            int expiryBatchSize
    ) {}

    public record Rollup(
            boolean enabled,
            long intervalMs
    ) {}

    public record Idempotency(
            boolean redisCacheEnabled,
            long ttlHours
    ) {}
}
