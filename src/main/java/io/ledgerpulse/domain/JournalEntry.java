package io.ledgerpulse.domain;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record JournalEntry(
        UUID journalEntryId,
        String idempotencyKey,
        EntryType entryType,
        String status,
        String referenceId,
        String strategyUsed,
        UUID reversedEntryId,
        String metadataJson,
        Instant createdAt,
        List<LedgerPosting> postings
) {}
