package io.ledgerpulse.exception;

import org.springframework.http.HttpStatus;
import java.util.UUID;

public class InsufficientFundsException extends LedgerException {
    public InsufficientFundsException(UUID accountId, long available, long requested) {
        super(HttpStatus.UNPROCESSABLE_ENTITY, "INSUFFICIENT_FUNDS",
                "Account " + accountId + " has available balance " + available + " minor units, requested " + requested);
    }
}
