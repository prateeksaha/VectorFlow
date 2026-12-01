package com.vectorflow.ingestion.embedding;

import com.vectorflow.common.event.DocumentIngestEvent;
import com.vectorflow.common.model.ChunkEmbeddingResult;
import com.vectorflow.ingestion.chunking.DocumentChunkingService;
import com.vectorflow.ingestion.metrics.IngestionMetrics;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Orchestrates the chunk → embed pipeline for a single {@link DocumentIngestEvent}.
 *
 * <p>Flow:
 * <ol>
 *   <li>Delegate to {@link DocumentChunkingService} to split the document.</li>
 *   <li>Call {@link EmbeddingModel#embed(String)} for each chunk via Spring AI.
 *       Spring AI abstracts the provider (OpenAI, Ollama, Bedrock …) — zero
 *       code change needed to swap models.</li>
 *   <li>Wrap each result in a {@link ChunkEmbeddingResult} with a deterministic
 *       Qdrant point UUID derived from {@code documentId + chunkIndex}.</li>
 * </ol>
 *
 * <p>Embedding latency is recorded via {@link IngestionMetrics} and exposed on
 * the Prometheus {@code /actuator/prometheus} endpoint.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EmbeddingPipelineService {

    private final DocumentChunkingService chunkingService;
    private final EmbeddingModel          embeddingModel;
    private final IngestionMetrics        metrics;

    @Value("${spring.ai.ollama.embedding.model:nomic-embed-text}")
    private String activeModel;

    /**
     * Chunks and embeds a document.
     *
     * @param event source ingest event.
     * @return list of {@link ChunkEmbeddingResult}, one per chunk.
     */
    public List<ChunkEmbeddingResult> process(DocumentIngestEvent event) {
        List<String> chunks = chunkingService.chunk(event);
        if (chunks.isEmpty()) return List.of();

        List<ChunkEmbeddingResult> results = new ArrayList<>(chunks.size());

        for (int i = 0; i < chunks.size(); i++) {
            String chunk = chunks.get(i);

            // Record per-embedding latency
            Timer.Sample sample = metrics.startEmbeddingTimer();
            // Spring AI 1.0.0-M1: EmbeddingModel.embed(String) returns List<Double>
            List<Double> vector;
            try {
                vector = embeddingModel.embed(chunk);
                metrics.stopEmbeddingTimer(sample, "success");
            } catch (Exception ex) {
                metrics.stopEmbeddingTimer(sample, "error");
                throw ex;
            }

            // Deterministic Qdrant point ID: UUID v5-like from documentId+chunkIndex
            String pointId = deterministicUuid(event.documentId(), i);

            Map<String, String> meta = new HashMap<>(
                    event.metadata() != null ? event.metadata() : Map.of()
            );
            meta.put("chunkIndex", String.valueOf(i));
            meta.put("documentId", event.documentId());
            meta.put("title",      event.title());
            meta.put("modelId",    activeModel);

            results.add(new ChunkEmbeddingResult(
                    event.documentId(), i, chunk, vector, activeModel, pointId, meta
            ));
        }

        log.info("documentId={} embedded {} chunk(s) using model={}",
                event.documentId(), results.size(), activeModel);
        return results;
    }

    /**
     * Produces a stable UUID from {@code documentId + "_" + chunkIndex}.
     * Ensures that re-embedding the same document overwrites existing points
     * rather than creating duplicates.
     */
    private String deterministicUuid(String documentId, int chunkIndex) {
        String seed = documentId + "_" + chunkIndex;
        return UUID.nameUUIDFromBytes(seed.getBytes()).toString();
    }
}
