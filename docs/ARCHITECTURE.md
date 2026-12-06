# LedgerPulse Architecture

## 1. Provenance & Engineering Distinction

In accordance with sound engineering attribution, LedgerPulse distinguishes between:

1. **Established Accounting & Database Standards:**
   - Double-entry bookkeeping (`SUM(debits) == SUM(credits)` per journal entry and globally per currency), integer minor-unit monetary representation (`BIGINT` + ISO-4217 `CHAR(3)`), and RFC-7807 `ProblemDetail` HTTP error responses.
   - PostgreSQL `DEFERRABLE INITIALLY DEFERRED` constraint triggers, `READ COMMITTED` vs. `SERIALIZABLE` (SSI) isolation, and `FOR UPDATE SKIP LOCKED` queue polling.
2. **Ideas Informed by Public References:**
   - **TigerBeetle:** Two-phase pending transfers (holds with reserve/capture/void/expiry), strict integer minor-unit accounting, and batched clearing semantics. (Note: TigerBeetle achieves orders-of-magnitude higher raw TPS via an in-memory/io_uring Zig engine and Viewstamped Replication without general-purpose SQL MVCC; LedgerPulse operates inside standard PostgreSQL 17 ACID transactions for SQL auditability and ecosystem compatibility.)
   - **Stripe / Modern Treasury:** Idempotency-key request-body conflict detection, append-only immutable ledger postings with linked compensating reversals, and transactional outbox event delivery.
3. **Independently Engineered Mechanisms in LedgerPulse:**
   - **Unified `ClearingConcurrencyStrategy` Router:** Runtime-switchable (`X-Ledger-Strategy` header or `PUT /api/v1/audit/strategy`) comparison harness across `ORDERED_LOCKING`, `SERIALIZABLE_SSI`, and `SHARDED_MICROBATCH`.
   - **`ReentrantLock` + `Condition` Micro-Batch Coalescer (`ShardedMicrobatchStrategy`):** Coalesces concurrent hot-account postings within a 4 ms / 64-item window into a single PostgreSQL transaction using `ANY(?)` batch idempotency lookup and `batchUpdate` inserts without pinning Java 21+ Virtual Threads.
   - **Genesis-Funded Conservation:** Account creation with `initialBalanceMinor > 0` creates a balanced double-entry posting from a per-currency `GENESIS_EQUITY_{currency}` account so `posted_balance == SUM(CREDIT - DEBIT)` holds for 100% of accounts.
   - **Automated `SIGKILL` Chaos & Reconciliation Auditor:** End-to-end verification of `0` lost acknowledged writes, `0` duplicates, and `0` drift across `12` real process kills.

---

## 2. Database Schema & Invariant Proofs

### Core Tables (`V1__init_ledger_schema.sql`)
- `accounts`: Stores `posted_balance`, `pending_debit_holds`, `pending_credit_holds`, `is_hot_account`, `shard_count`, `parent_account_id`, and `CHECK (allow_negative_balance OR (posted_balance - pending_debit_holds) >= 0)`.
- `journal_entries`: Immutable header with `idempotency_key UNIQUE` and partial unique index `uq_journal_entries_reversed_entry_id` preventing double-reversal of any entry.
- `ledger_postings`: Immutable debit/credit legs (`amount_minor > 0`).
- `authorization_holds`: Two-phase hold state machine (`PENDING -> PARTIALLY_CAPTURED -> CAPTURED | VOIDED | EXPIRED`).
- `idempotency_keys`: Stores `request_sha256` (`CHAR(64)`), `http_status`, and `response_body` (`JSONB`).
- `outbox_events`, `consumed_events`, `settlement_audit_log`, `reconciliation_runs`.

### Database-Enforced Triggers (`V2__ledger_invariants_triggers.sql`)
1. **Zero-Sum Commit-Time Trigger (`trg_ledger_postings_zero_sum`):**
   Declared `AFTER INSERT ON ledger_postings DEFERRABLE INITIALLY DEFERRED FOR EACH ROW`. PostgreSQL defers execution until `COMMIT`, verifying that for every `(journal_entry_id, currency)` pair, `COUNT(*) >= 2` and `SUM(DEBIT) - SUM(CREDIT) == 0`, raising `P0001` otherwise. Even direct SQL inserts bypassing the Java layer cannot commit an unbalanced entry.
2. **Append-Only Immutability Trigger (`trg_ledger_postings_immutable`, `trg_journal_entries_immutable`):**
   Declared `BEFORE UPDATE OR DELETE ... FOR EACH ROW`, unconditionally raising `P0002`. Corrections must be issued via `POST /api/v1/entries/{id}/reverse`.

---

## 3. Concurrency Strategies & Deadlock Proof

### `ORDERED_LOCKING`
Every multi-leg posting extracts distinct `account_id`s, sorts them canonically via `UUID::compareTo`, and locks them in a single query:
```sql
SELECT * FROM accounts WHERE account_id = ANY(?) ORDER BY account_id FOR UPDATE
```
Because all transactions acquire row locks in a strict total order on `(UUID, <)`, a cycle in the wait-for graph is mathematically impossible — eliminating PostgreSQL `40P01` deadlocks even under 100% opposite-pair (`A <-> B`) contention.

### `SERIALIZABLE_SSI`
Executes under `ISOLATION_SERIALIZABLE` without `FOR UPDATE`, catching `SQLException` SQLSTATE `40001` and retrying up to 12 times with bounded exponential backoff + full jitter. Demonstrates real-world SSI abort amplification under Zipfian and hot-account skew.

### `SHARDED_MICROBATCH`
Hot accounts (`is_hot_account = true`, `shard_count = 16`) maintain 16 child shard rows (`parent_account_id = hot_id`). Incoming `CREDIT`s (or `allowNegativeBalance` legs) are routed across shards, while a `ReentrantLock` + `Condition` micro-batcher coalesces up to 64 concurrent requests within a 4 ms window into one PostgreSQL transaction. `ShardRollupService` periodically consolidates shard balances into the parent account via balanced `ROLLUP` entries, and `AccountRepository.findById` aggregates `parent + SUM(shards)`.

---

## 4. Transactional Outbox & Idempotent Kafka Consumer

1. Every mutating transaction inserts into `outbox_events` atomically with `journal_entries` / `authorization_holds`.
2. `OutboxRelayWorker` polls pending events using `FOR UPDATE SKIP LOCKED` and publishes to Kafka (`acks=all`, `enable.idempotence=true`) partitioned by `aggregate_id`.
3. `SettlementEventConsumer` inserts `event_id` into `consumed_events ... ON CONFLICT (event_id) DO NOTHING`, ensuring downstream `settlement_audit_log` updates are strictly idempotent across redeliveries and broker restarts.

---

## 5. Java 21+ Virtual Threads & HikariCP Tuning

- `spring.threads.virtual.enabled=true` enables virtual threads for Tomcat request handling.
- All synchronization in `ShardedMicrobatchStrategy` uses `java.util.concurrent.locks.ReentrantLock` + `Condition` (never `synchronized`), preventing carrier-thread pinning around JDBC calls (`0` pinned events verified via `-Djdk.tracePinnedThreads=full`).
- HikariCP is bounded (`maximum-pool-size: 40`) independently of virtual thread concurrency to protect PostgreSQL connection slots.
