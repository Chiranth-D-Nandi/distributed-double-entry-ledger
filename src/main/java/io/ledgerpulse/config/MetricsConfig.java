package io.ledgerpulse.config;

import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class MetricsConfig {

    private final Map<ConcurrencyStrategyType, Counter> committedCounters = new EnumMap<>(ConcurrencyStrategyType.class);
    private final Map<ConcurrencyStrategyType, Timer> txLatencyTimers = new EnumMap<>(ConcurrencyStrategyType.class);
    private final Counter ssiRetriesCounter;
    private final Counter deadlocksCounter;
    private final Counter idempotencyReplaysCounter;
    private final Counter idempotencyConflictsCounter;
    private final DistributionSummary microbatchSizeSummary;
    private final AtomicReference<Double> outboxLagSeconds = new AtomicReference<>(0.0);

    public MetricsConfig(MeterRegistry registry) {
        for (ConcurrencyStrategyType strategy : ConcurrencyStrategyType.values()) {
            committedCounters.put(strategy, Counter.builder("ledger.tx.committed")
                    .tag("strategy", strategy.name())
                    .description("Total committed ledger transactions by concurrency strategy")
                    .register(registry));
            txLatencyTimers.put(strategy, Timer.builder("ledger.tx.latency")
                    .tag("strategy", strategy.name())
                    .publishPercentileHistogram(true)
                    .description("Ledger transaction commit latency by concurrency strategy")
                    .register(registry));
        }

        this.ssiRetriesCounter = Counter.builder("ledger.ssi.retries")
                .description("Total PostgreSQL 40001 serialization failure retries")
                .register(registry);
        this.deadlocksCounter = Counter.builder("ledger.deadlocks")
                .description("Total PostgreSQL 40P01 deadlocks observed")
                .register(registry);
        this.idempotencyReplaysCounter = Counter.builder("ledger.idempotency.replays")
                .description("Total idempotency replays served")
                .register(registry);
        this.idempotencyConflictsCounter = Counter.builder("ledger.idempotency.conflicts")
                .description("Total idempotency SHA-256 payload mismatch conflicts (409)")
                .register(registry);
        this.microbatchSizeSummary = DistributionSummary.builder("ledger.microbatch.size")
                .description("Number of clearing requests coalesced per micro-batch commit")
                .register(registry);

        Gauge.builder("ledger.outbox.lag.seconds", outboxLagSeconds, AtomicReference::get)
                .description("Age in seconds of oldest pending outbox event")
                .register(registry);
    }

    public void recordCommitted(ConcurrencyStrategyType strategy) {
        committedCounters.get(strategy).increment();
    }

    public Timer txTimer(ConcurrencyStrategyType strategy) {
        return txLatencyTimers.get(strategy);
    }

    public void recordSsiRetry() {
        ssiRetriesCounter.increment();
    }

    public void recordDeadlock() {
        deadlocksCounter.increment();
    }

    public void recordIdempotencyReplay() {
        idempotencyReplaysCounter.increment();
    }

    public void recordIdempotencyConflict() {
        idempotencyConflictsCounter.increment();
    }

    public void recordMicrobatchSize(int size) {
        microbatchSizeSummary.record(size);
    }

    public void setOutboxLagSeconds(double lagSeconds) {
        outboxLagSeconds.set(lagSeconds);
    }
}
