package com.vectorflow.retrieval.dto;

import com.vectorflow.common.model.SearchResult;

import java.time.Instant;
import java.util.List;

/**
 * HTTP response envelope for the retrieval API.
 *
 * @param query     The original query string.
 * @param results   Ranked list of matching chunks.
 * @param totalHits Number of results returned.
 * @param searchedAt Wall-clock time the search was executed.
 */
public record SearchResponse(
        String            query,
        List<SearchResult> results,
        int               totalHits,
        Instant           searchedAt
) {
    public static SearchResponse of(String query, List<SearchResult> results) {
        return new SearchResponse(query, results, results.size(), Instant.now());
    }
}
