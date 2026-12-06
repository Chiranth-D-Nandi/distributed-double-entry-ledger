package io.ledgerpulse.api;

import io.ledgerpulse.api.dto.CaptureHoldRequest;
import io.ledgerpulse.api.dto.CreateHoldRequest;
import io.ledgerpulse.api.dto.HoldResponse;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.service.HoldService;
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
@RequestMapping("/api/v1/holds")
public class HoldController {

    private final HoldService holdService;

    public HoldController(HoldService holdService) {
        this.holdService = holdService;
    }

    @PostMapping
    public ResponseEntity<HoldResponse> createHold(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody CreateHoldRequest request
    ) {
        return toResponseEntity(holdService.createHold(idempotencyKey, request));
    }

    @PostMapping("/{holdId}/capture")
    public ResponseEntity<HoldResponse> captureHold(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @PathVariable UUID holdId,
            @Valid @RequestBody(required = false) CaptureHoldRequest request
    ) {
        return toResponseEntity(holdService.captureHold(idempotencyKey, holdId, request));
    }

    @PostMapping("/{holdId}/void")
    public ResponseEntity<HoldResponse> voidHold(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @PathVariable UUID holdId
    ) {
        return toResponseEntity(holdService.voidHold(idempotencyKey, holdId));
    }

    @GetMapping("/{holdId}")
    public ResponseEntity<HoldResponse> getHold(@PathVariable UUID holdId) {
        return ResponseEntity.ok(holdService.getHold(holdId));
    }

    private <T> ResponseEntity<T> toResponseEntity(IdempotencyOutcome<T> outcome) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(outcome.httpStatus());
        if (outcome.replayed()) {
            builder.header("X-Idempotency-Replayed", "true");
        }
        return builder.body(outcome.body());
    }
}
