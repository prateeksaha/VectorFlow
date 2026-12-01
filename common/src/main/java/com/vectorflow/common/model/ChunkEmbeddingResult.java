package com.vectorflow.common.model;

import java.util.List;
import java.util.Map;

/**
 * Intermediate result produced after a document is chunked and embedded.
 * Carried in-memory through the ingestion pipeline — never serialised to Kafka.
 *
 * @param documentId   Source document identifier.
 * @param chunkIndex   Zero-based position of this chunk within the document.
 * @param chunkText    Raw text of the chunk.
 * @param vector       Dense float embedding produced by the active model.
 * @param modelId      Identifier of the embedding model that produced {@code vector}.
 * @param pointId      Qdrant point UUID (deterministic: documentId + chunkIndex).
 * @param metadata     Merged metadata from the original event plus chunk position.
 */
public record ChunkEmbeddingResult(
        String documentId,
        int chunkIndex,
        String chunkText,
        List<Double> vector,
        String modelId,
        String pointId,
        Map<String, String> metadata
) {}
