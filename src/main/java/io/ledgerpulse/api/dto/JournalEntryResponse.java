package io.ledgerpulse.api.dto;

import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.domain.JournalEntry;
import io.ledgerpulse.domain.LedgerPosting;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record JournalEntryResponse(
        UUID journalEntryId,
        String idempotencyKey,
        EntryType entryType,
        String status,
        String referenceId,
        String strategyUsed,
        UUID reversedEntryId,
        Instant createdAt,
        List<LedgerPosting> postings
) {
    public static JournalEntryResponse from(JournalEntry e) {
        return new JournalEntryResponse(
                e.journalEntryId(),
                e.idempotencyKey(),
                e.entryType(),
                e.status(),
                e.referenceId(),
                e.strategyUsed(),
                e.reversedEntryId(),
                e.createdAt(),
                e.postings()
        );
    }
}
