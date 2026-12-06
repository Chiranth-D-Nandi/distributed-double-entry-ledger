-- LedgerPulse V1: Core Double-Entry Ledger, Holds, Idempotency, Outbox, and Audit Schema

CREATE TABLE accounts (
    account_id             UUID PRIMARY KEY,
    external_code          VARCHAR(128) NOT NULL UNIQUE,
    account_type           VARCHAR(24)  NOT NULL CHECK (account_type IN ('ASSET', 'LIABILITY', 'EQUITY', 'REVENUE', 'EXPENSE', 'CLEARING')),
    currency               CHAR(3)      NOT NULL,
    allow_negative_balance BOOLEAN      NOT NULL DEFAULT FALSE,
    is_hot_account         BOOLEAN      NOT NULL DEFAULT FALSE,
    shard_count            INT          NOT NULL DEFAULT 0 CHECK (shard_count >= 0),
    parent_account_id      UUID         NULL REFERENCES accounts (account_id),
    posted_balance         BIGINT       NOT NULL DEFAULT 0,
    pending_debit_holds    BIGINT       NOT NULL DEFAULT 0 CHECK (pending_debit_holds >= 0),
    pending_credit_holds   BIGINT       NOT NULL DEFAULT 0 CHECK (pending_credit_holds >= 0),
    version                BIGINT       NOT NULL DEFAULT 0,
    created_at             TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_non_negative_balance CHECK (allow_negative_balance OR (posted_balance - pending_debit_holds) >= 0)
);

CREATE INDEX idx_accounts_parent_id ON accounts (parent_account_id) WHERE parent_account_id IS NOT NULL;
CREATE INDEX idx_accounts_currency ON accounts (currency);

CREATE TABLE journal_entries (
    journal_entry_id  UUID PRIMARY KEY,
    idempotency_key   VARCHAR(255) NOT NULL UNIQUE,
    entry_type        VARCHAR(24)  NOT NULL CHECK (entry_type IN ('POSTING', 'HOLD_RESERVE', 'HOLD_CAPTURE', 'HOLD_VOID', 'REVERSAL', 'ROLLUP')),
    status            VARCHAR(24)  NOT NULL DEFAULT 'COMMITTED',
    reference_id      VARCHAR(255) NULL,
    strategy_used     VARCHAR(32)  NOT NULL DEFAULT 'ORDERED_LOCKING',
    reversed_entry_id UUID         NULL REFERENCES journal_entries (journal_entry_id),
    metadata          JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_journal_entries_reversed_entry_id
    ON journal_entries (reversed_entry_id)
    WHERE reversed_entry_id IS NOT NULL;

CREATE INDEX idx_journal_entries_created_at ON journal_entries (created_at DESC);

CREATE TABLE ledger_postings (
    posting_id       UUID PRIMARY KEY,
    journal_entry_id UUID        NOT NULL REFERENCES journal_entries (journal_entry_id),
    account_id       UUID        NOT NULL REFERENCES accounts (account_id),
    currency         CHAR(3)     NOT NULL,
    direction        VARCHAR(6)  NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount_minor     BIGINT      NOT NULL CHECK (amount_minor > 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_ledger_postings_entry ON ledger_postings (journal_entry_id);
CREATE INDEX idx_ledger_postings_account_created ON ledger_postings (account_id, created_at DESC);

CREATE TABLE authorization_holds (
    hold_id                UUID PRIMARY KEY,
    idempotency_key        VARCHAR(255) NOT NULL UNIQUE,
    source_account_id      UUID         NOT NULL REFERENCES accounts (account_id),
    destination_account_id UUID         NOT NULL REFERENCES accounts (account_id),
    currency               CHAR(3)      NOT NULL,
    authorized_minor       BIGINT       NOT NULL CHECK (authorized_minor > 0),
    captured_minor         BIGINT       NOT NULL DEFAULT 0 CHECK (captured_minor >= 0 AND captured_minor <= authorized_minor),
    status                 VARCHAR(24)  NOT NULL CHECK (status IN ('PENDING', 'PARTIALLY_CAPTURED', 'CAPTURED', 'VOIDED', 'EXPIRED')),
    expires_at             TIMESTAMPTZ  NOT NULL,
    created_at             TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at             TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_auth_holds_expiry ON authorization_holds (expires_at) WHERE status IN ('PENDING', 'PARTIALLY_CAPTURED');
CREATE INDEX idx_auth_holds_source ON authorization_holds (source_account_id, status);

CREATE TABLE idempotency_keys (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    endpoint        VARCHAR(128) NOT NULL,
    request_sha256  CHAR(64)     NOT NULL,
    http_status     INT          NOT NULL,
    response_body   JSONB        NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_idempotency_expires ON idempotency_keys (expires_at);

CREATE TABLE outbox_events (
    event_id        UUID PRIMARY KEY,
    aggregate_type  VARCHAR(64)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    partition_key   VARCHAR(128) NOT NULL,
    payload         JSONB        NOT NULL,
    status          VARCHAR(16)  NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    retry_count     INT          NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ  NULL
);

CREATE INDEX idx_outbox_pending ON outbox_events (next_attempt_at, created_at) WHERE status = 'PENDING';

CREATE TABLE consumed_events (
    event_id     UUID PRIMARY KEY,
    aggregate_id UUID        NOT NULL,
    event_type   VARCHAR(64) NOT NULL,
    payload      JSONB       NOT NULL,
    consumed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE settlement_audit_log (
    audit_id     UUID PRIMARY KEY,
    event_id     UUID        NOT NULL UNIQUE REFERENCES consumed_events (event_id),
    aggregate_id UUID        NOT NULL,
    event_type   VARCHAR(64) NOT NULL,
    total_minor  BIGINT      NOT NULL DEFAULT 0,
    currency     CHAR(3)     NULL,
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE reconciliation_runs (
    run_id                UUID PRIMARY KEY,
    started_at            TIMESTAMPTZ NOT NULL,
    completed_at          TIMESTAMPTZ NULL,
    status                VARCHAR(16) NOT NULL CHECK (status IN ('RUNNING', 'PASSED', 'FAILED')),
    accounts_checked      INT         NOT NULL DEFAULT 0,
    entries_checked       INT         NOT NULL DEFAULT 0,
    holds_checked         INT         NOT NULL DEFAULT 0,
    zero_sum_violations   INT         NOT NULL DEFAULT 0,
    balance_drift_count   INT         NOT NULL DEFAULT 0,
    hold_drift_count      INT         NOT NULL DEFAULT 0,
    orphaned_outbox_count INT         NOT NULL DEFAULT 0,
    details               JSONB       NOT NULL DEFAULT '{}'::jsonb
);
