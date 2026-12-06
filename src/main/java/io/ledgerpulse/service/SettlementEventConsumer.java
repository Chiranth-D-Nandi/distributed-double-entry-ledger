package io.ledgerpulse.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Idempotent downstream settlement consumer proving zero duplicate side effects
 * under Kafka redelivery or process restarts.
 */
@Service
public class SettlementEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(SettlementEventConsumer.class);

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public SettlementEventConsumer(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${ledger.outbox.topic:ledgerpulse.events}",
            groupId = "${spring.kafka.consumer.group-id:ledgerpulse-settlement-consumer}"
    )
    @Transactional
    public void onMessage(ConsumerRecord<String, String> record) {
        String eventIdStr = headerString(record, "event_id");
        String eventType = headerString(record, "event_type");
        String aggIdStr = headerString(record, "aggregate_id");

        UUID eventId = eventIdStr != null ? UUID.fromString(eventIdStr) : UUID.nameUUIDFromBytes(record.value().getBytes(StandardCharsets.UTF_8));
        UUID aggregateId = aggIdStr != null ? UUID.fromString(aggIdStr) : UUID.randomUUID();
        if (eventType == null) {
            eventType = "UNKNOWN";
        }

        int inserted = jdbcTemplate.update(
                "INSERT INTO consumed_events (event_id, aggregate_id, event_type, payload) " +
                        "VALUES (?, ?, ?, ?::jsonb) ON CONFLICT (event_id) DO NOTHING",
                eventId, aggregateId, eventType, record.value()
        );

        if (inserted == 0) {
            log.debug("Duplicate Kafka event {} ignored idempotently", eventId);
            return;
        }

        long totalMinor = 0L;
        String currency = null;
        try {
            JsonNode node = objectMapper.readTree(record.value());
            if (node.has("postings") && node.get("postings").isArray()) {
                for (JsonNode p : node.get("postings")) {
                    if ("CREDIT".equals(p.path("direction").asText())) {
                        totalMinor += p.path("amountMinor").asLong(0L);
                        currency = p.path("currency").asText(null);
                    }
                }
            } else if (node.has("authorizedMinor")) {
                totalMinor = node.path("authorizedMinor").asLong(0L);
                currency = node.path("currency").asText(null);
            }
        } catch (Exception ignored) {}

        jdbcTemplate.update(
                "INSERT INTO settlement_audit_log (audit_id, event_id, aggregate_id, event_type, total_minor, currency) " +
                        "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING",
                UUID.randomUUID(), eventId, aggregateId, eventType, totalMinor, currency
        );
    }

    private String headerString(ConsumerRecord<String, String> record, String key) {
        Header h = record.headers().lastHeader(key);
        return h != null ? new String(h.value(), StandardCharsets.UTF_8) : null;
    }
}
