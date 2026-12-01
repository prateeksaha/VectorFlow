package com.vectorflow.ingestion.consumer;

import com.vectorflow.common.event.DeadLetterEvent;
import com.vectorflow.common.event.DocumentIngestEvent;
import com.vectorflow.ingestion.metrics.IngestionMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Custom error handler that publishes a {@link DeadLetterEvent} to the DLQ topic
 * after the Spring {@link org.springframework.kafka.listener.DefaultErrorHandler}
 * exhausts all back-off retries.
 *
 * <p>The DLQ event carries the original payload, error details and provenance
 * (source topic, partition, offset) so an operator can replay or investigate
 * failed events without losing information.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IngestionErrorHandler implements CommonErrorHandler {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final IngestionMetrics              metrics;

    @Value("${vectorflow.kafka.topics.dead-letter}")
    private String deadLetterTopic;

    @Override
    public boolean handleOne(
            Exception thrownException,
            ConsumerRecord<?, ?> record,
            org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
            MessageListenerContainer container) {

        if (record.value() instanceof DocumentIngestEvent original) {
            int partition = record.partition();
            long offset   = record.offset();

            DeadLetterEvent dlq = DeadLetterEvent.of(
                    original,
                    thrownException,
                    3,                          // max attempts wired in KafkaConfig
                    record.topic(),
                    partition,
                    offset
            );

            kafkaTemplate.send(deadLetterTopic, original.documentId(), dlq);
            metrics.recordDlq(original.eventType().name());

            log.error("Event routed to DLQ documentId={} topic={} partition={} offset={} error={}",
                    original.documentId(), record.topic(), partition, offset,
                    thrownException.getMessage());
        }

        // Return true = offset committed (don't block on DLQ'd message)
        return true;
    }
}
