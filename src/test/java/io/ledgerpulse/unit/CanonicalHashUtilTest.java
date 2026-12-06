package io.ledgerpulse.unit;

import io.ledgerpulse.config.JacksonConfig;
import io.ledgerpulse.idempotency.CanonicalHashUtil;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CanonicalHashUtilTest {

    private final CanonicalHashUtil hashUtil = new CanonicalHashUtil(new JacksonConfig().canonicalObjectMapper());

    @Test
    void identicalContentWithDifferentKeyOrderProducesSameSha256() {
        Map<String, Object> m1 = new LinkedHashMap<>();
        m1.put("amount", 5000);
        m1.put("currency", "USD");
        m1.put("nested", Map.of("b", 2, "a", 1));

        Map<String, Object> m2 = new LinkedHashMap<>();
        m2.put("nested", Map.of("a", 1, "b", 2));
        m2.put("currency", "USD");
        m2.put("amount", 5000);

        assertThat(hashUtil.sha256Hex(m1)).isEqualTo(hashUtil.sha256Hex(m2));
        assertThat(hashUtil.sha256Hex(m1)).hasSize(64);
    }

    @Test
    void modifiedAmountProducesDifferentSha256() {
        Map<String, Object> m1 = Map.of("amount", 5000, "currency", "USD");
        Map<String, Object> m2 = Map.of("amount", 5001, "currency", "USD");

        assertThat(hashUtil.sha256Hex(m1)).isNotEqualTo(hashUtil.sha256Hex(m2));
    }
}
