package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;

public class UnbalancedEntryException extends LedgerException {
    public UnbalancedEntryException(String message) {
        super(HttpStatus.BAD_REQUEST, "UNBALANCED_JOURNAL_ENTRY", message);
    }
}
