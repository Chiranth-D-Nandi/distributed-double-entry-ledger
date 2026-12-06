package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;
import java.util.UUID;

public class AccountNotFoundException extends LedgerException {
    public AccountNotFoundException(UUID accountId) {
        super(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account not found: " + accountId);
    }
}
