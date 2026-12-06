package io.ledgerpulse.domain;

import java.time.Instant;
import java.util.UUID;

public record LedgerPosting(
        UUID postingId,
        UUID journalEntryId,
        UUID accountId,
        String currency,
        PostingDirection direction,
        long amountMinor,
        Instant createdAt
) {}
