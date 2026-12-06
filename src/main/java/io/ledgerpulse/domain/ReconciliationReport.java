package io.ledgerpulse.domain;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record ReconciliationReport(
        UUID runId,
        Instant startedAt,
        Instant completedAt,
        String status,
        int accountsChecked,
        int entriesChecked,
        int holdsChecked,
        int zeroSumViolations,
        int balanceDriftCount,
        int holdDriftCount,
        int orphanedOutboxCount,
        Map<String, Object> details
) {}
