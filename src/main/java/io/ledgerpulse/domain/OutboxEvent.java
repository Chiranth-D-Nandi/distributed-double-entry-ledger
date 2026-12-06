package io.ledgerpulse.domain;

import java.time.Instant;
import java.util.UUID;

public record OutboxEvent(
        UUID eventId,
        String aggregateType,
        UUID aggregateId,
        String eventType,
        String partitionKey,
        String payloadJson,
        String status,
        int retryCount,
        Instant nextAttemptAt,
        Instant createdAt,
        Instant publishedAt
) {}
