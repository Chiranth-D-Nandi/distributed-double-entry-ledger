package io.ledgerpulse.api;

import io.ledgerpulse.concurrency.StrategyRouter;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.ReconciliationReport;
import io.ledgerpulse.service.ReconciliationService;
import io.ledgerpulse.service.ShardRollupService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/audit")
public class AuditController {

    private final ReconciliationService reconciliationService;
    private final StrategyRouter strategyRouter;
    private final ShardRollupService shardRollupService;

    public AuditController(
            ReconciliationService reconciliationService,
            StrategyRouter strategyRouter,
            ShardRollupService shardRollupService
    ) {
        this.reconciliationService = reconciliationService;
        this.strategyRouter = strategyRouter;
        this.shardRollupService = shardRollupService;
    }

    @PostMapping("/reconcile")
    public ResponseEntity<ReconciliationReport> reconcile() {
        return ResponseEntity.ok(reconciliationService.reconcile());
    }

    @PostMapping("/rollup")
    public ResponseEntity<Map<String, Object>> triggerRollup() {
        int rolledUp = shardRollupService.rollupShards();
        return ResponseEntity.ok(Map.of("shardsRolledUp", rolledUp));
    }

    @GetMapping("/strategy")
    public ResponseEntity<Map<String, Object>> getStrategy() {
        return ResponseEntity.ok(Map.of("defaultStrategy", strategyRouter.getDefaultStrategy().name()));
    }

    @PutMapping("/strategy")
    public ResponseEntity<Map<String, Object>> setStrategy(@RequestParam ConcurrencyStrategyType strategy) {
        strategyRouter.setDefaultStrategy(strategy);
        return ResponseEntity.ok(Map.of("defaultStrategy", strategy.name()));
    }
}
