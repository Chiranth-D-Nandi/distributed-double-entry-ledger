package io.ledgerpulse.api;

import io.ledgerpulse.api.dto.CreateJournalEntryRequest;
import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.service.JournalService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/entries")
public class JournalController {

    private final JournalService journalService;

    public JournalController(JournalService journalService) {
        this.journalService = journalService;
    }

    @PostMapping
    public ResponseEntity<JournalEntryResponse> postEntry(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestHeader(value = "X-Ledger-Strategy", required = false) ConcurrencyStrategyType strategy,
            @Valid @RequestBody CreateJournalEntryRequest request
    ) {
        IdempotencyOutcome<JournalEntryResponse> outcome =
                journalService.postEntry(idempotencyKey, request, strategy);
        return toResponseEntity(outcome);
    }

    @PostMapping("/{journalEntryId}/reverse")
    public ResponseEntity<JournalEntryResponse> reverseEntry(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestHeader(value = "X-Ledger-Strategy", required = false) ConcurrencyStrategyType strategy,
            @PathVariable UUID journalEntryId
    ) {
        IdempotencyOutcome<JournalEntryResponse> outcome =
                journalService.reverseEntry(idempotencyKey, journalEntryId, strategy);
        return toResponseEntity(outcome);
    }

    @GetMapping("/{journalEntryId}")
    public ResponseEntity<JournalEntryResponse> getEntry(@PathVariable UUID journalEntryId) {
        return ResponseEntity.ok(journalService.getEntry(journalEntryId));
    }

    private <T> ResponseEntity<T> toResponseEntity(IdempotencyOutcome<T> outcome) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(outcome.httpStatus());
        if (outcome.replayed()) {
            builder.header("X-Idempotency-Replayed", "true");
        }
        return builder.body(outcome.body());
    }
}
