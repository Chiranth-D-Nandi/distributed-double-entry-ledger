package io.ledgerpulse.concurrency;

import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class StrategyRouter {

    private final Map<ConcurrencyStrategyType, ClearingConcurrencyStrategy> strategies =
            new EnumMap<>(ConcurrencyStrategyType.class);
    private final AtomicReference<ConcurrencyStrategyType> activeDefault;

    public StrategyRouter(List<ClearingConcurrencyStrategy> strategyList, LedgerProperties properties) {
        for (ClearingConcurrencyStrategy s : strategyList) {
            strategies.put(s.type(), s);
        }
        this.activeDefault = new AtomicReference<>(properties.concurrency().strategy());
    }

    public ClearingConcurrencyStrategy resolve(ConcurrencyStrategyType override) {
        ConcurrencyStrategyType target = override != null ? override : activeDefault.get();
        return strategies.get(target);
    }

    public ConcurrencyStrategyType getDefaultStrategy() {
        return activeDefault.get();
    }

    public void setDefaultStrategy(ConcurrencyStrategyType strategy) {
        activeDefault.set(strategy);
    }
}
