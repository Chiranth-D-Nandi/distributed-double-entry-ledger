package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;

public class ConcurrencyExhaustedException extends LedgerException {
    public ConcurrencyExhaustedException(String message) {
        super(HttpStatus.SERVICE_UNAVAILABLE, "CONCURRENCY_RETRIES_EXHAUSTED", message);
    }
}
