package io.ledgerpulse.concurrency;

import io.ledgerpulse.api.dto.CreateJournalEntryRequest;
import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;

import java.util.UUID;

public interface ClearingConcurrencyStrategy {

    record PostingCommand(
            String idempotencyKey,
            String requestSha256,
            String endpoint,
            CreateJournalEntryRequest request,
            EntryType entryType,
            UUID reversedEntryId
    ) {}

    ConcurrencyStrategyType type();

    IdempotencyOutcome<JournalEntryResponse> executePosting(PostingCommand command);
}
