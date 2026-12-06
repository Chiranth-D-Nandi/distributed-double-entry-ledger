# LedgerPulse Benchmarks, Chaos & JFR Profiling

## 1. Test Environment

- **Host OS:** Windows 11 + WSL2 (`Ubuntu 24.04.3 LTS`)
- **JVM:** Oracle JDK `25.0.1` (bytecode target Java 21, `-Xms1g -Xmx2g -XX:+UseZGC -XX:+ZGenerational`, Virtual Threads enabled)
- **Database:** PostgreSQL `17.12` (`max_connections=200`, `shared_buffers=512MB`, `synchronous_commit=on`)
- **Cache & Broker:** Redis `7.4` / Apache Kafka `3.9.0` (KRaft mode, 12 partitions)
- **Pool:** HikariCP `maximum-pool-size=40`
- **Load Generator:** `scripts/run_benchmarks.py` (24 concurrent HTTP workers, 10s per cell, 200 standard accounts + 1 hot account with 16 shards)

---

## 2. Controlled 3-Strategy × 3-Workload Results

Raw JSON: [benchmark_results.json](file:///c:/Users/chiranth/Downloads/net/benchmarks/results/benchmark_results.json)

| Workload | Strategy | Committed Tx | Errors | Error % | TPS | p50 (ms) | p95 (ms) | p99 (ms) | SSI Retries |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `uniform` | `ORDERED_LOCKING` | 2,222 | 0 | 0.00% | **493.79** | 43.27 | 80.56 | 171.66 | 0 |
| `uniform` | `SERIALIZABLE_SSI` | 2,459 | 25 | 1.01% | 262.69 | 51.85 | 260.95 | 608.31 | 3,859 |
| `uniform` | `SHARDED_MICROBATCH` | 1,412 | 0 | 0.00% | 151.42 | 147.52 | 179.27 | 270.72 | 0 |
| `zipfian` | `ORDERED_LOCKING` | 3,993 | 0 | 0.00% | **425.81** | 18.04 | 353.98 | 586.70 | 0 |
| `zipfian` | `SERIALIZABLE_SSI` | 2,607 | 84 | 3.12% | 272.84 | 26.34 | 296.08 | 555.21 | 4,670 |
| `zipfian` | `SHARDED_MICROBATCH` | 1,500 | 0 | 0.00% | 159.49 | 141.58 | 162.79 | 244.68 | 0 |
| `hot_account` | `ORDERED_LOCKING` | 1,073 | 0 | 0.00% | 112.46 | 26.18 | 271.04 | 7,342.49 | 0 |
| `hot_account` | `SERIALIZABLE_SSI` | 744 | 117 | 13.59% | 77.34 | 105.83 | 593.79 | 723.35 | 4,888 |
| `hot_account` | `SHARDED_MICROBATCH` | 1,528 | 0 | 0.00% | **162.85** | 139.45 | **154.92** | **175.34** | 0 |

### Engineering Analysis & Trade-offs
- **Uniform & Moderate Zipfian:** `ORDERED_LOCKING` achieves the highest throughput (**493.79 TPS** uniform, **425.81 TPS** Zipfian) because transactions across 200 distinct accounts rarely collide and commit immediately without waiting for a micro-batch window.
- **Extreme Single Hot-Account Saturation:** `ORDERED_LOCKING` hits PostgreSQL's single-row lock serialization wall (**112.46 TPS**, p99 **7,342.49 ms**). `SERIALIZABLE_SSI` collapses under `40001` aborts (**77.34 TPS**, **13.59%** failure rate, **4,888** retries). `SHARDED_MICROBATCH` breaks past the single-row lock ceiling (**162.85 TPS**, **0.00%** errors, p99 **175.34 ms** — **41.9× lower p99** than `ORDERED_LOCKING`).
- **Honest Trade-offs & Hardware Context:** `SHARDED_MICROBATCH` trades ~135–147 ms of batching/round-trip latency (over Windows-to-WSL2 TCP loopback with `synchronous_commit=on`) and multi-row read aggregation (`parent + SUM(shards)`) for bounded tail latency and zero abort storms under extreme hot-account contention.

---

## 3. Seeded `SIGKILL` Chaos Verification

Raw JSON: [chaos_report.json](file:///c:/Users/chiranth/Downloads/net/benchmarks/results/chaos_report.json)

- **Kill Cycles:** `12` real `SIGKILL` process terminations (`kill -9` / `TerminateProcess`) + mid-flight Kafka broker restart
- **Acknowledged Transactions:** `1,759`
- **Matched Journal Entries in PostgreSQL:** `1,759` (`0` lost acknowledged writes)
- **Zero-Sum / Balance Drift / Hold Drift:** `0` / `0` / `0`
- **Outbox Events Published:** `1,765 / 1,765` (`0` orphaned)
- **Reconciliation Status:** `PASSED`

---

## 4. JFR Profiling & Virtual Thread Pinning

Raw Report: [jfr_summary.md](file:///c:/Users/chiranth/Downloads/net/benchmarks/results/jfr_summary.md)  
Recording: `benchmarks/results/ledgerpulse.jfr` (4.5 MB, captured with `-XX:StartFlightRecording=settings=profile` + `-Djdk.tracePinnedThreads=full` under 16-thread `SHARDED_MICROBATCH` hot-account load)

- **Virtual Thread Pinning Occurrences (`-Djdk.tracePinnedThreads=full`):** **`0`**
- **`jdk.VirtualThreadPinned` Events in JFR:** **`0`**
- **Note on Environment:** Native `async-profiler` Linux `perf_event` flamegraphs were not used on the Windows host; built-in JDK 25 JFR (`jcmd JFR.dump` + `jfr summary` + `jfr print`) was used instead.

---

## 5. Known Limitations & Future Work

- **Multi-Batch Parallelism:** `ShardedMicrobatchStrategy` currently uses a single active batch leader; partitioning micro-batch queues by target account shard would scale throughput further on multi-core PostgreSQL hosts.
- **JDBC Batch Wire Rewriting:** Enabling `?reWriteBatchedInserts=true` on the PostgreSQL JDBC URL further compresses `batchUpdate` network round-trips.
- **Multi-Region Consensus:** LedgerPulse targets single-region PostgreSQL ACID durability; active-active multi-region clearing would require Raft/Paxos consensus or Citus/CockroachDB sharding.
