package io.ledgerpulse.api.dto;

import io.ledgerpulse.domain.PostingDirection;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.util.UUID;

public record PostingLegRequest(
        @NotNull UUID accountId,
        @NotBlank @Pattern(regexp = "^[A-Z]{3}$") String currency,
        @NotNull PostingDirection direction,
        @Min(1) long amountMinor
) {}
