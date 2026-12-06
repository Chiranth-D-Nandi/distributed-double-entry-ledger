package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;

public class InvalidHoldStateException extends LedgerException {
    public InvalidHoldStateException(String message) {
        super(HttpStatus.CONFLICT, "INVALID_HOLD_STATE", message);
    }
}
