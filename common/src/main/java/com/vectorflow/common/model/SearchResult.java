package com.vectorflow.common.model;

import java.util.Map;

/**
 * A single ranked result returned by the retrieval service.
 *
 * @param documentId  Source document identifier.
 * @param chunkIndex  Zero-based chunk position within the source document.
 * @param chunkText   Raw text of the matching chunk.
 * @param score       Cosine similarity score in [0, 1].
 * @param metadata    Key-value metadata stored alongside the vector in Qdrant.
 */
public record SearchResult(
        String documentId,
        int chunkIndex,
        String chunkText,
        double score,
        Map<String, Object> metadata
) {}
