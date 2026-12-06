package io.ledgerpulse.domain;

import java.time.Instant;
import java.util.UUID;

public record AuthorizationHold(
        UUID holdId,
        String idempotencyKey,
        UUID sourceAccountId,
        UUID destinationAccountId,
        String currency,
        long authorizedMinor,
        long capturedMinor,
        HoldStatus status,
        Instant expiresAt,
        Instant createdAt,
        Instant updatedAt
) {
    public long remainingMinor() {
        return authorizedMinor - capturedMinor;
    }
}
