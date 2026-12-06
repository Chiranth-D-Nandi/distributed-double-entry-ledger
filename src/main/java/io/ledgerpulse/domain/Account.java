package io.ledgerpulse.domain;

import java.time.Instant;
import java.util.UUID;

public record Account(
        UUID accountId,
        String externalCode,
        AccountType accountType,
        String currency,
        boolean allowNegativeBalance,
        boolean isHotAccount,
        int shardCount,
        UUID parentAccountId,
        long postedBalance,
        long pendingDebitHolds,
        long pendingCreditHolds,
        long version,
        Instant createdAt
) {
    public long availableBalance() {
        return postedBalance - pendingDebitHolds;
    }
}
