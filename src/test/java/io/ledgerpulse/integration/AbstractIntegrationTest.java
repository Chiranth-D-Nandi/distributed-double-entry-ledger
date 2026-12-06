package io.ledgerpulse.integration;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;

@SpringBootTest
public abstract class AbstractIntegrationTest {

    private static final boolean DOCKER_AVAILABLE = checkDocker();
    private static PostgreSQLContainer<?> postgres;
    private static RedpandaContainer redpanda;

    private static boolean checkDocker() {
        try {
            return DockerClientFactory.instance().isDockerAvailable();
        } catch (Throwable t) {
            return false;
        }
    }

    static {
        if (DOCKER_AVAILABLE) {
            postgres = new PostgreSQLContainer<>("postgres:17-alpine")
                    .withDatabaseName("ledgerpulse")
                    .withUsername("ledger")
                    .withPassword("ledger_secret");
            postgres.start();

            redpanda = new RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v24.2.12");
            redpanda.start();
        }
    }

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        if (DOCKER_AVAILABLE) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl);
            registry.add("spring.datasource.username", postgres::getUsername);
            registry.add("spring.datasource.password", postgres::getPassword);
            registry.add("spring.kafka.bootstrap-servers", redpanda::getBootstrapServers);
            registry.add("ledger.idempotency.redis-cache-enabled", () -> "false");
        } else {
            registry.add("spring.datasource.url", () -> "jdbc:postgresql://localhost:5432/ledgerpulse");
            registry.add("spring.datasource.username", () -> "ledger");
            registry.add("spring.datasource.password", () -> "ledger_secret");
            registry.add("spring.kafka.bootstrap-servers", () -> "localhost:19092");
            registry.add("ledger.idempotency.redis-cache-enabled", () -> "true");
        }
    }
}
