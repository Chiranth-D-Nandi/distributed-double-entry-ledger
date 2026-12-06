package io.ledgerpulse.service;

import io.ledgerpulse.config.LedgerProperties;
import io.ledgerpulse.config.MetricsConfig;
import io.ledgerpulse.domain.OutboxEvent;
import io.ledgerpulse.repository.OutboxRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class OutboxRelayWorker {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayWorker.class);

    private final TransactionTemplate txTemplate;
    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final LedgerProperties properties;
    private final MetricsConfig metrics;

    public OutboxRelayWorker(
            PlatformTransactionManager txManager,
            OutboxRepository outboxRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            LedgerProperties properties,
            MetricsConfig metrics
    ) {
        this.txTemplate = new TransactionTemplate(txManager);
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${ledger.outbox.poll-interval-ms:50}")
    public int pollAndPublish() {
        if (!properties.outbox().enabled()) {
            return 0;
        }
        try {
            metrics.setOutboxLagSeconds(outboxRepository.computeOldestPendingLagSeconds());
        } catch (Exception ignored) {}

        Integer published = txTemplate.execute(status -> {
            List<OutboxEvent> batch = outboxRepository.pollPendingForUpdate(properties.outbox().batchSize());
            if (batch.isEmpty()) {
                return 0;
            }
            List<UUID> succeededIds = new ArrayList<>(batch.size());
            String topic = properties.outbox().topic();

            for (OutboxEvent event : batch) {
                try {
                    ProducerRecord<String, String> record = new ProducerRecord<>(
                            topic, event.partitionKey(), event.payloadJson());
                    record.headers().add("event_id", event.eventId().toString().getBytes(StandardCharsets.UTF_8));
                    record.headers().add("event_type", event.eventType().getBytes(StandardCharsets.UTF_8));
                    record.headers().add("aggregate_id", event.aggregateId().toString().getBytes(StandardCharsets.UTF_8));

                    kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
                    succeededIds.add(event.eventId());
                } catch (Exception ex) {
                    int nextRetry = event.retryCount() + 1;
                    boolean deadLetter = nextRetry >= properties.outbox().maxRetries();
                    long backoffSec = Math.min(60, 1L << Math.min(nextRetry, 6));
                    outboxRepository.markRetryOrDeadLetter(
                            event.eventId(), nextRetry, Instant.now().plusSeconds(backoffSec), deadLetter);
                    log.warn("Outbox publish failed for eventId={} (retry={}, deadLetter={}): {}",
                            event.eventId(), nextRetry, deadLetter, ex.getMessage());
                }
            }

            if (!succeededIds.isEmpty()) {
                outboxRepository.markPublished(succeededIds);
            }
            return succeededIds.size();
        });

        return published != null ? published : 0;
    }
}
