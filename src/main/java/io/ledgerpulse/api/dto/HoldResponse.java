package io.ledgerpulse.api.dto;

import io.ledgerpulse.domain.AuthorizationHold;
import io.ledgerpulse.domain.HoldStatus;

import java.time.Instant;
import java.util.UUID;

public record HoldResponse(
        UUID holdId,
        String idempotencyKey,
        UUID sourceAccountId,
        UUID destinationAccountId,
        String currency,
        long authorizedMinor,
        long capturedMinor,
        long remainingMinor,
        HoldStatus status,
        Instant expiresAt,
        Instant createdAt,
        Instant updatedAt,
        UUID captureJournalEntryId
) {
    public static HoldResponse from(AuthorizationHold h, UUID captureEntryId) {
        return new HoldResponse(
                h.holdId(),
                h.idempotencyKey(),
                h.sourceAccountId(),
                h.destinationAccountId(),
                h.currency(),
                h.authorizedMinor(),
                h.capturedMinor(),
                h.remainingMinor(),
                h.status(),
                h.expiresAt(),
                h.createdAt(),
                h.updatedAt(),
                captureEntryId
        );
    }
}
