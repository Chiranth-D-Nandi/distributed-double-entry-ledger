package io.ledgerpulse.unit;

import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.concurrency.LedgerPostingExecutor;
import io.ledgerpulse.config.JacksonConfig;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.exception.UnbalancedEntryException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LedgerPostingExecutorTest {

    private final LedgerPostingExecutor executor = new LedgerPostingExecutor(
            null, null, null, null, new JacksonConfig().objectMapper());

    @Test
    void acceptsMultiLegBalancedEntry() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID c = UUID.randomUUID();

        List<PostingLegRequest> legs = List.of(
                new PostingLegRequest(a, "USD", PostingDirection.DEBIT, 1000),
                new PostingLegRequest(b, "USD", PostingDirection.CREDIT, 970),
                new PostingLegRequest(c, "USD", PostingDirection.CREDIT, 30)
        );

        assertThatCode(() -> executor.validateBalanced(legs)).doesNotThrowAnyException();
    }

    @Test
    void rejectsUnbalancedEntry() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();

        List<PostingLegRequest> legs = List.of(
                new PostingLegRequest(a, "USD", PostingDirection.DEBIT, 1000),
                new PostingLegRequest(b, "USD", PostingDirection.CREDIT, 999)
        );

        assertThatThrownBy(() -> executor.validateBalanced(legs))
                .isInstanceOf(UnbalancedEntryException.class);
    }

    @Test
    void rejectsCrossCurrencyImbalance() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();

        List<PostingLegRequest> legs = List.of(
                new PostingLegRequest(a, "USD", PostingDirection.DEBIT, 1000),
                new PostingLegRequest(b, "EUR", PostingDirection.CREDIT, 1000)
        );

        assertThatThrownBy(() -> executor.validateBalanced(legs))
                .isInstanceOf(UnbalancedEntryException.class);
    }
}
