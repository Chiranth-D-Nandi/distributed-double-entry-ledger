package io.ledgerpulse.domain;

public enum ConcurrencyStrategyType {
    ORDERED_LOCKING,
    SERIALIZABLE_SSI,
    SHARDED_MICROBATCH
}
