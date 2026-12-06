package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;
import java.util.UUID;

public class DuplicateReversalException extends LedgerException {
    public DuplicateReversalException(UUID entryId) {
        super(HttpStatus.CONFLICT, "DUPLICATE_REVERSAL", "Journal entry " + entryId + " has already been reversed.");
    }
}
