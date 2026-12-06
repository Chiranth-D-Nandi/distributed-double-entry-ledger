package io.ledgerpulse.domain;

public enum PostingDirection {
    DEBIT,
    CREDIT;

    public PostingDirection opposite() {
        return this == DEBIT ? CREDIT : DEBIT;
    }
}
