package io.ledgerpulse.service;

import io.ledgerpulse.domain.ReconciliationReport;
import io.ledgerpulse.repository.ReconciliationRepository;
import org.springframework.stereotype.Service;

@Service
public class ReconciliationService {

    private final ReconciliationRepository reconciliationRepository;

    public ReconciliationService(ReconciliationRepository reconciliationRepository) {
        this.reconciliationRepository = reconciliationRepository;
    }

    public ReconciliationReport reconcile() {
        return reconciliationRepository.runFullAudit();
    }
}
