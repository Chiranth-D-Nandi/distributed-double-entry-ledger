package io.ledgerpulse.api.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

public record CreateJournalEntryRequest(
        @Size(max = 255) String referenceId,
        Map<String, Object> metadata,
        @NotEmpty @Size(min = 2, message = "At least 2 posting legs are required") @Valid List<PostingLegRequest> postings
) {}
