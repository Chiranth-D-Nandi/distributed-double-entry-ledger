package io.ledgerpulse.api.dto;

import jakarta.validation.constraints.Min;

public record CaptureHoldRequest(
        @Min(1) Long amountMinor
) {}
