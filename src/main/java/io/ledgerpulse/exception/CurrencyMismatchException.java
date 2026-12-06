package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;

public class CurrencyMismatchException extends LedgerException {
    public CurrencyMismatchException(String message) {
        super(HttpStatus.BAD_REQUEST, "CURRENCY_MISMATCH", message);
    }
}
