package io.ledgerpulse.api.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.util.UUID;

public record CreateHoldRequest(
        @NotNull UUID sourceAccountId,
        @NotNull UUID destinationAccountId,
        @NotBlank @Pattern(regexp = "^[A-Z]{3}$") String currency,
        @Min(1) long amountMinor,
        @Min(1) long ttlSeconds
) {}
