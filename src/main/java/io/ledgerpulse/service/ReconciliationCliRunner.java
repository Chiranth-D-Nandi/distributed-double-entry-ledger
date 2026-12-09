package io.ledgerpulse.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.ledgerpulse.domain.ReconciliationReport;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

/**
 * Standalone CLI mode for the Reconciliation Auditor:
 * run with `--reconcile` (e.g. `java -jar ledgerpulse.jar --reconcile --spring.main.web-application-type=none`).
 */
@Component
public class ReconciliationCliRunner implements ApplicationRunner {

    private final ReconciliationService reconciliationService;
    private final ObjectMapper objectMapper;
    private final ApplicationContext context;

    public ReconciliationCliRunner(
            ReconciliationService reconciliationService,
            ObjectMapper objectMapper,
            ApplicationContext context
    ) {
        this.reconciliationService = reconciliationService;
        this.objectMapper = objectMapper;
        this.context = context;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (!args.containsOption("reconcile")) {
            return;
        }
        ReconciliationReport report = reconciliationService.reconcile();
        System.out.println(objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(report));
        int exitCode = "PASSED".equals(report.status()) ? 0 : 1;
        SpringApplication.exit(context, () -> exitCode);
        System.exit(exitCode);
    }
}
