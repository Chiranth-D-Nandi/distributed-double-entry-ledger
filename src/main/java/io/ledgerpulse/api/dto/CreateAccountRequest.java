package io.ledgerpulse.api.dto;

import io.ledgerpulse.domain.AccountType;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record CreateAccountRequest(
        @NotBlank @Size(max = 128) String externalCode,
        @NotNull AccountType accountType,
        @NotBlank @Pattern(regexp = "^[A-Z]{3}$", message = "Currency must be 3-letter ISO-4217 code") String currency,
        boolean allowNegativeBalance,
        boolean isHotAccount,
        @Min(0) int shardCount,
        @Min(0) long initialBalanceMinor
) {}
