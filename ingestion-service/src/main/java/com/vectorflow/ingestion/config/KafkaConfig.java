package com.vectorflow.ingestion.config;

import com.vectorflow.common.event.DeadLetterEvent;
import com.vectorflow.common.event.DocumentIngestEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka infrastructure configuration.
 *
 * <p>Design decisions:
 * <ul>
 *   <li>Manual offset commit ({@code MANUAL_IMMEDIATE}) – offsets are committed only
 *       after successful Qdrant upsert, ensuring at-least-once delivery.</li>
 *   <li>Exponential back-off with 3 retries before routing to the DLQ.</li>
 *   <li>Three partitions on the ingest topic – supports parallel consumption
 *       with one consumer per partition (scale horizontally as needed).</li>
 *   <li>Replication factor 1 is fine for local/dev; set to 3 in production.</li>
 * </ul>
 */
@Configuration
public class KafkaConfig {

    /* ── topic names ────────────────────────────────────────────────────── */

    @Value("${vectorflow.kafka.topics.document-ingest}")
    private String documentIngestTopic;

    @Value("${vectorflow.kafka.topics.dead-letter}")
    private String deadLetterTopic;

    @Value("${vectorflow.kafka.topics.model-change}")
    private String modelChangeTopic;

    @Value("${vectorflow.kafka.topics.re-embed}")
    private String reEmbedTopic;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /* ── topic declarations ─────────────────────────────────────────────── */

    @Bean
    public NewTopic documentIngestTopic() {
        return TopicBuilder.name(documentIngestTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic deadLetterTopic() {
        return TopicBuilder.name(deadLetterTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic modelChangeTopic() {
        return TopicBuilder.name(modelChangeTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic reEmbedTopic() {
        return TopicBuilder.name(reEmbedTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    /* ── consumer factory ───────────────────────────────────────────────── */

    @Bean
    public ConsumerFactory<String, DocumentIngestEvent> consumerFactory() {
        JsonDeserializer<DocumentIngestEvent> deserializer =
                new JsonDeserializer<>(DocumentIngestEvent.class, false);
        deserializer.addTrustedPackages("com.vectorflow.*");

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "vectorflow-ingestion-group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Manual commit — only ack after successful Qdrant upsert
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Fetch up to 10 records at a time for micro-batching
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), deserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, DocumentIngestEvent>
    kafkaListenerContainerFactory(
            ConsumerFactory<String, DocumentIngestEvent> consumerFactory,
            DefaultErrorHandler errorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, DocumentIngestEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // 3 concurrent threads → 3 partitions consumed in parallel
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    /**
     * Exponential back-off: 1 s → 2 s → 4 s (3 retries), then DLQ.
     * The {@link org.springframework.kafka.listener.DeadLetterPublishingRecoverer}
     * is wired in {@link com.vectorflow.ingestion.consumer.IngestionErrorHandler}.
     */
    @Bean
    public DefaultErrorHandler errorHandler(
            org.springframework.kafka.listener.DeadLetterPublishingRecoverer recoverer) {
        ExponentialBackOff backOff = new ExponentialBackOff(1_000L, 2.0);
        backOff.setMaxAttempts(3);
        return new DefaultErrorHandler(recoverer, backOff);
    }

    /* ── producer factory (DLQ + re-embed topic) ────────────────────────── */

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Idempotent producer — prevents duplicate Kafka messages on retry
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public org.springframework.kafka.listener.DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, Object> kafkaTemplate) {
        return new org.springframework.kafka.listener.DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new org.apache.kafka.common.TopicPartition(deadLetterTopic, 0)
        );
    }
}
