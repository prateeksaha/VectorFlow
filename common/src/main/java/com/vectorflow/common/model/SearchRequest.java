package com.vectorflow.common.model;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * Shared search-request contract used by the retrieval service REST API.
 *
 * @param query      Natural-language query to embed and search.
 * @param topK       Number of nearest-neighbour results to return (1–50).
 * @param scoreThreshold Minimum cosine similarity score (0.0–1.0). Results below
 *                       this threshold are filtered out.
 */
public record SearchRequest(

        @NotBlank
        String query,

        @Min(1) @Max(50)
        int topK,

        @Min(0) @Max(1)
        double scoreThreshold
) {
    /** Default factory with sensible production defaults. */
    public static SearchRequest of(String query) {
        return new SearchRequest(query, 5, 0.70);
    }
}
