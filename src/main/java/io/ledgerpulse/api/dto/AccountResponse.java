package io.ledgerpulse.api.dto;

import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.AccountType;

import java.time.Instant;
import java.util.UUID;

public record AccountResponse(
        UUID accountId,
        String externalCode,
        AccountType accountType,
        String currency,
        boolean allowNegativeBalance,
        boolean isHotAccount,
        int shardCount,
        long postedBalanceMinor,
        long pendingDebitHoldsMinor,
        long pendingCreditHoldsMinor,
        long availableBalanceMinor,
        long version,
        Instant createdAt
) {
    public static AccountResponse from(Account a) {
        return new AccountResponse(
                a.accountId(),
                a.externalCode(),
                a.accountType(),
                a.currency(),
                a.allowNegativeBalance(),
                a.isHotAccount(),
                a.shardCount(),
                a.postedBalance(),
                a.pendingDebitHolds(),
                a.pendingCreditHolds(),
                a.availableBalance(),
                a.version(),
                a.createdAt()
        );
    }
}
