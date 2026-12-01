package com.vectorflow.ingestion.consumer;

import com.vectorflow.common.event.DocumentIngestEvent;
import com.vectorflow.common.model.ChunkEmbeddingResult;
import com.vectorflow.ingestion.embedding.EmbeddingPipelineService;
import com.vectorflow.ingestion.idempotency.IdempotencyService;
import com.vectorflow.ingestion.metrics.IngestionMetrics;
import com.vectorflow.ingestion.qdrant.QdrantVectorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Core Kafka consumer for the {@code document-ingest} topic.
 *
 * <p>Processing pipeline per message:
 * <ol>
 *   <li><strong>Idempotency check</strong> — skip if the {@code idempotencyKey}
 *       was already processed (Redis lookup, O(1)).</li>
 *   <li><strong>Route by event type</strong>:
 *     <ul>
 *       <li>{@code UPSERT / RE_EMBED} → chunk → embed → Qdrant upsert.</li>
 *       <li>{@code DELETE}            → delete all Qdrant points for documentId.</li>
 *     </ul>
 *   </li>
 *   <li><strong>Mark processed</strong> in Redis (idempotency TTL).</li>
 *   <li><strong>Manual ACK</strong> — offset committed only after all steps succeed.</li>
 * </ol>
 *
 * <p>On failure the {@link org.springframework.kafka.listener.DefaultErrorHandler}
 * (configured in {@link com.vectorflow.ingestion.config.KafkaConfig}) retries
 * with exponential back-off and routes to the DLQ after exhausting retries.
 *
 * <p>All blocking I/O (embedding API + Qdrant gRPC) runs on virtual threads
 * — no platform-thread starvation under high concurrency.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DocumentIngestionConsumer {

    private final EmbeddingPipelineService embeddingPipeline;
    private final QdrantVectorService      qdrantService;
    private final IdempotencyService       idempotencyService;
    private final IngestionMetrics         metrics;

    @KafkaListener(
            topics       = "${vectorflow.kafka.topics.document-ingest}",
            groupId      = "vectorflow-ingestion-group",
            concurrency  = "3",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            ConsumerRecord<String, DocumentIngestEvent> record,
            Acknowledgment ack,
            @Header(KafkaHeaders.OFFSET)    long offset,
            @Header(KafkaHeaders.PARTITION) int  partition) {

        DocumentIngestEvent event = record.value();
        log.info("Received event documentId={} type={} offset={} partition={}",
                event.documentId(), event.eventType(), offset, partition);

        // ── 1. Idempotency guard ───────────────────────────────────────────
        if (idempotencyService.isAlreadyProcessed(event.idempotencyKey())) {
            metrics.recordIdempotencySkip();
            ack.acknowledge();
            return;
        }

        try {
            // ── 2. Route by event type ─────────────────────────────────────
            switch (event.eventType()) {
                case UPSERT, RE_EMBED -> handleUpsert(event);
                case DELETE           -> handleDelete(event);
            }

            // ── 3. Mark idempotency key as processed ───────────────────────
            idempotencyService.markProcessed(event.idempotencyKey());
            metrics.recordEventProcessed(event.eventType().name(), "success");

            // ── 4. Manual ACK — only after everything succeeds ─────────────
            ack.acknowledge();
            log.info("Successfully processed documentId={} type={}",
                    event.documentId(), event.eventType());

        } catch (Exception ex) {
            metrics.recordEventProcessed(event.eventType().name(), "error");
            log.error("Failed to process documentId={} type={}: {}",
                    event.documentId(), event.eventType(), ex.getMessage(), ex);
            // Re-throw so DefaultErrorHandler can apply back-off + DLQ routing
            throw new IngestionProcessingException(
                    "Processing failed for documentId=" + event.documentId(), ex);
        }
    }

    /* ── private handlers ───────────────────────────────────────────────── */

    private void handleUpsert(DocumentIngestEvent event) throws Exception {
        List<ChunkEmbeddingResult> chunks = embeddingPipeline.process(event);
        if (chunks.isEmpty()) {
            log.warn("documentId={} produced no chunks — nothing to upsert", event.documentId());
            return;
        }
        qdrantService.upsert(chunks);
    }

    private void handleDelete(DocumentIngestEvent event) throws Exception {
        qdrantService.deleteByDocumentId(event.documentId());
        // Clear idempotency key so the document can be re-ingested later
        idempotencyService.clear(event.idempotencyKey());
    }
}
