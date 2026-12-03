package com.vectorflow.mcp.service;

import com.vectorflow.common.event.DocumentIngestEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Thin Kafka publisher used by the MCP ingest/delete tools.
 *
 * <p>Instead of calling the ingestion-service's internal code directly
 * (which would create a hard classpath dependency between modules), the MCP
 * server publishes the same {@link DocumentIngestEvent} that the
 * ingestion-service already consumes. This keeps every service independently
 * deployable and uses Kafka as the integration point — exactly the existing
 * architecture.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class McpKafkaGateway {

    private final KafkaTemplate<String, DocumentIngestEvent> kafkaTemplate;

    @Value("${vectorflow.kafka.ingest-topic:document-ingest}")
    private String ingestTopic;

    /**
     * Publishes a {@link DocumentIngestEvent} to the ingest topic.
     * The document key is the {@code documentId} so Kafka guarantees
     * ordering for all events on the same document.
     *
     * @param event the event to publish (UPSERT or DELETE)
     */
    public void publish(DocumentIngestEvent event) {
        log.info("[McpKafkaGateway] Publishing {} event for documentId={}",
                event.eventType(), event.documentId());
        kafkaTemplate.send(ingestTopic, event.documentId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("[McpKafkaGateway] Failed to publish event for documentId={}",
                                event.documentId(), ex);
                    } else {
                        log.debug("[McpKafkaGateway] Event published — topic={} partition={} offset={}",
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
