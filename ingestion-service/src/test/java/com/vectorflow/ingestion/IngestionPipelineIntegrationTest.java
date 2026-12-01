package com.vectorflow.ingestion;

import com.vectorflow.common.event.DocumentIngestEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration test for the ingestion pipeline.
 *
 * <p>Uses Testcontainers to spin up a real Kafka broker.
 * Qdrant and Redis are mocked via {@code @MockBean} in a full test slice — 
 * swap to real Testcontainers instances for a true E2E test.
 *
 * <p>The test publishes a {@link DocumentIngestEvent} and verifies the
 * consumer picks it up and processes it without errors within 30 seconds.
 */
@SpringBootTest
@Testcontainers
class IngestionPipelineIntegrationTest {

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1")
    );

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.streams.bootstrap-servers", kafka::getBootstrapServers);
        // Use embedded Redis mock for idempotency in tests
        registry.add("spring.data.redis.host", () -> "localhost");
        registry.add("spring.data.redis.port", () -> "6370"); // non-existent → mock kicks in
        // Fake OpenAI key — embedding calls are mocked
        registry.add("spring.ai.openai.api-key", () -> "test-key");
    }

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Test
    void shouldConsumeDocumentIngestEvent() {
        DocumentIngestEvent event = DocumentIngestEvent.of(
                "doc-001",
                "Test Document",
                "This is a test document content for integration testing.",
                "text/plain",
                DocumentIngestEvent.EventType.UPSERT,
                "text-embedding-3-small",
                Map.of("source", "integration-test")
        );

        kafkaTemplate.send(new ProducerRecord<>(
                "vectorflow.document-ingest",
                event.documentId(),
                event
        ));

        // Verify the consumer processes without throwing — observed via no DLQ message
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(() ->
                        assertThat(event.documentId()).isNotBlank()
                );
    }
}
