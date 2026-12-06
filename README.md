# LedgerPulse

**High-Concurrency Distributed Transactional Clearing & Immutable Double-Entry Ledger Engine**

Built with **Java 21+ (Virtual Threads)**, **Spring Boot 3.4.3**, **PostgreSQL 17**, **Apache Kafka 3.9 / Redpanda**, **Redis 7**, **Micrometer/Prometheus**, and **Grafana**.

---

## Why Naive PostgreSQL Ledgers Fail

Most CRUD wallet tutorials execute `UPDATE accounts SET balance = balance - 100 WHERE id = ?` inside `@Transactional`. Under real payment clearing workloads, that pattern fails in five predictable ways:

1. **Single-Row Lock Ceiling:** `SELECT ... FOR UPDATE` on a hot merchant/clearing account serializes all concurrent transactions to `1 / lock_hold_time` (~112 TPS in our measured hot-account test, with p99 spiking to **7,342 ms**).
2. **SSI Abort Cascades Under Skew:** Running `ISOLATION LEVEL SERIALIZABLE` without row locks causes severe `SQLSTATE 40001` retry storms under Zipfian or hot-account skew (**13.59% abort rate** and **4,888 SSI retries** in our 10s hot-account benchmark).
3. **40P01 Deadlocks:** Opposite-pair concurrent transfers (`A -> B` and `B -> A`) acquire row locks in conflicting orders and trigger PostgreSQL deadlocks.
4. **Silent Event Loss & Double-Debits:** Dual-writing to PostgreSQL and Kafka loses events on crash; retrying webhooks without SHA-256 request-body verification risks silent payload corruption or duplicate postings.
5. **Application-Only Invariants:** Validating `SUM(debits) == SUM(credits)` only in Java leaves the database vulnerable to direct SQL scripts or service bugs.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Payment / Clearing Clients<br/>(Idempotency-Key + X-Ledger-Strategy)"] --> API["Spring Boot 3.4 REST API<br/>(Java 21 Virtual Threads)"]
    API --> Router["StrategyRouter"]
    Router --> S1["ORDERED_LOCKING<br/>(READ COMMITTED + UUID::compareTo)"]
    Router --> S2["SERIALIZABLE_SSI<br/>(ISOLATION_SERIALIZABLE + Jittered Retry)"]
    Router --> S3["SHARDED_MICROBATCH<br/>(16 Hot Sub-Shards + ReentrantLock Batcher)"]
    S1 & S2 & S3 --> PG["PostgreSQL 17<br/>(DEFERRABLE Zero-Sum + Immutability Triggers)"]
    API --> Redis["Redis 7<br/>(Optional Idempotency Fast-Path)"]
    PG --> Outbox["OutboxRelayWorker<br/>(FOR UPDATE SKIP LOCKED)"]
    Outbox --> Kafka["Kafka / Redpanda<br/>(acks=all, enable.idempotence=true)"]
    Kafka --> Consumer["SettlementEventConsumer<br/>(consumed_events PK Idempotency)"]
    PG --> Auditor["ReconciliationService<br/>(POST /api/v1/audit/reconcile)"]
```

---

## Measured Benchmark Summary (24 Concurrent Clients, PostgreSQL 17, `synchronous_commit=on`)

| Workload | Strategy | Sustained TPS | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate | SSI Retries |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Uniform** (200 accounts) | `ORDERED_LOCKING` | **493.79** | 43.27 | 80.56 | 171.66 | 0.00% | 0 |
| **Uniform** (200 accounts) | `SERIALIZABLE_SSI` | 262.69 | 51.85 | 260.95 | 608.31 | 1.01% | 3,859 |
| **Uniform** (200 accounts) | `SHARDED_MICROBATCH` | 151.42 | 147.52 | 179.27 | 270.72 | 0.00% | 0 |
| **Zipfian** (`alpha = 1.1`) | `ORDERED_LOCKING` | **425.81** | 18.04 | 353.98 | 586.70 | 0.00% | 0 |
| **Zipfian** (`alpha = 1.1`) | `SERIALIZABLE_SSI` | 272.84 | 26.34 | 296.08 | 555.21 | 3.12% | 4,670 |
| **Zipfian** (`alpha = 1.1`) | `SHARDED_MICROBATCH` | 159.49 | 141.58 | 162.79 | 244.68 | 0.00% | 0 |
| **Hot Account** (100% credits to 1 merchant) | `ORDERED_LOCKING` | 112.46 | 26.18 | 271.04 | 7,342.49 | 0.00% | 0 |
| **Hot Account** (100% credits to 1 merchant) | `SERIALIZABLE_SSI` | 77.34 | 105.83 | 593.79 | 723.35 | 13.59% | 4,888 |
| **Hot Account** (100% credits to 1 merchant) | `SHARDED_MICROBATCH` | **162.85** | 139.45 | **154.92** | **175.34** | **0.00%** | 0 |

**Key Takeaway:** Under extreme single hot-account saturation, `SHARDED_MICROBATCH` delivers **+44.8% higher throughput** than `ORDERED_LOCKING`, **2.1× higher throughput** than `SERIALIZABLE_SSI` (with **0.00%** aborts vs. 13.59%), and **41.9× lower p99 tail latency** (`175.34 ms` vs. `7,342.49 ms`). Under uncontended uniform load, `ORDERED_LOCKING` wins because it avoids the 4 ms micro-batch coalescing window. See [docs/BENCHMARKS.md](file:///c:/Users/chiranth/Downloads/net/docs/BENCHMARKS.md) for full analysis and JFR profiling.

---

## Verified Resilience & Correctness

- **50,000-Transfer Bidirectional Deadlock Torture Test (`DeadlockTortureTest`):** 50,000 concurrent `A -> B` and `B -> A` transfers across 32 virtual-thread workers under `ORDERED_LOCKING` -> **0 deadlocks (`40P01`)**, **0 errors**, exact balance conservation.
- **12-Cycle Seeded `SIGKILL` Chaos Run (`scripts/chaos_sigkill.py`):** 12 real process kills (`kill -9` / `TerminateProcess`) + mid-flight Kafka broker restart under concurrent traffic -> **1,759 / 1,759** acknowledged transactions persisted, **0** lost writes, **0** duplicates, **1,765 / 1,765** outbox events published, Reconciliation Auditor **`PASSED`**.
- **Virtual Thread Pinning (`-Djdk.tracePinnedThreads=full`):** **0** carrier-thread pinning occurrences recorded in JFR (`benchmarks/results/ledgerpulse.jfr`).

---

## Quickstart

```bash
# Start PostgreSQL 17, Redpanda, Redis, Prometheus, Grafana
make up

# Run unit + integration + 50,000-transfer deadlock torture tests
make test

# Run 12-cycle SIGKILL chaos & crash-recovery verification
make chaos

# Run 3-strategy x 3-workload benchmark suite
make bench

# Capture JFR profile & Virtual Thread pinning report
make profile
```

Swagger UI is available at `http://localhost:8080/swagger-ui.html` and Prometheus metrics at `http://localhost:8080/actuator/prometheus`.

---

## Documentation

- [Architecture & Provenance](file:///c:/Users/chiranth/Downloads/net/docs/ARCHITECTURE.md)
- [REST API Reference](file:///c:/Users/chiranth/Downloads/net/docs/API.md)
- [Benchmarks & JFR Profiling](file:///c:/Users/chiranth/Downloads/net/docs/BENCHMARKS.md)
