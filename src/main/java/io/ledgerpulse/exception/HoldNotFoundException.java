package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;
import java.util.UUID;

public class HoldNotFoundException extends LedgerException {
    public HoldNotFoundException(UUID holdId) {
        super(HttpStatus.NOT_FOUND, "HOLD_NOT_FOUND", "Authorization hold not found: " + holdId);
    }
}
