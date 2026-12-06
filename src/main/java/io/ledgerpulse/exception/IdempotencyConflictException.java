package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;

public class IdempotencyConflictException extends LedgerException {
    public IdempotencyConflictException(String idempotencyKey) {
        super(HttpStatus.CONFLICT, "IDEMPOTENCY_PAYLOAD_MISMATCH",
                "Idempotency-Key '" + idempotencyKey + "' was already used with a different request payload.");
    }
}
