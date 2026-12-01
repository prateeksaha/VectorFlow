package com.vectorflow.retrieval.controller;

import com.vectorflow.common.model.SearchRequest;
import com.vectorflow.common.model.SearchResult;
import com.vectorflow.retrieval.dto.SearchResponse;
import com.vectorflow.retrieval.service.RetrievalService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

/**
 * REST API for semantic document retrieval.
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code POST /api/v1/search}        – full search with all options.</li>
 *   <li>{@code GET  /api/v1/search?q=...}  – quick single-param search (topK=5, threshold=0.7).</li>
 * </ul>
 *
 * <p>Both endpoints block on virtual threads — the caller never waits for
 * a platform thread to become available.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/search")
@RequiredArgsConstructor
public class RetrievalController {

    private final RetrievalService retrievalService;

    /**
     * Full-featured search with configurable topK and score threshold.
     *
     * <pre>
     * POST /api/v1/search
     * {
     *   "query": "what is the refund policy?",
     *   "topK": 5,
     *   "scoreThreshold": 0.72
     * }
     * </pre>
     */
    @PostMapping
    public ResponseEntity<SearchResponse> search(
            @Valid @RequestBody SearchRequest request)
            throws ExecutionException, InterruptedException {

        log.info("Search request query='{}' topK={} threshold={}",
                request.query(), request.topK(), request.scoreThreshold());

        List<SearchResult> results = retrievalService.search(request);
        return ResponseEntity.ok(SearchResponse.of(request.query(), results));
    }

    /**
     * Quick GET search — handy for browser/curl testing.
     *
     * <pre>
     * GET /api/v1/search?q=what+is+the+refund+policy
     * </pre>
     */
    @GetMapping
    public ResponseEntity<SearchResponse> quickSearch(
            @RequestParam("q") String query,
            @RequestParam(value = "topK",      defaultValue = "5")    int topK,
            @RequestParam(value = "threshold", defaultValue = "0.70") double threshold)
            throws ExecutionException, InterruptedException {

        SearchRequest request = new SearchRequest(query, topK, threshold);
        List<SearchResult> results = retrievalService.search(request);
        return ResponseEntity.ok(SearchResponse.of(query, results));
    }
}
