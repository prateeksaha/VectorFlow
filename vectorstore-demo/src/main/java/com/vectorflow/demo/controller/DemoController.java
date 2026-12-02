package com.vectorflow.demo.controller;

import com.vectorflow.common.model.SearchResult;
import com.vectorflow.demo.service.RawGrpcSearchService;
import com.vectorflow.demo.service.SpringVectorStoreService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * REST controller exposing all demo endpoints.
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code POST /demo/ingest}         — store a document via Spring AI VectorStore</li>
 *   <li>{@code GET  /demo/search/spring}  — search using Spring AI VectorStore</li>
 *   <li>{@code GET  /demo/search/raw}     — search using raw Qdrant gRPC client</li>
 *   <li>{@code GET  /demo/compare}        — run BOTH searches and show side-by-side</li>
 * </ul>
 *
 * <p>All endpoints hit the same Qdrant collection ({@code vectorflow-docs})
 * that the ingestion-service populates. You do not need separate data —
 * ingest something via ingestion-service on port 8080 and immediately
 * query it here on port 8082.
 */
@Slf4j
@RestController
@RequestMapping("/demo")
@RequiredArgsConstructor
public class DemoController {

    private final SpringVectorStoreService springVectorStoreService;
    private final RawGrpcSearchService     rawGrpcSearchService;

    // ── INGEST ────────────────────────────────────────────────────────────

    /**
     * Stores a document chunk into Qdrant using Spring AI VectorStore.
     *
     * <p>Try:
     * <pre>
     * POST http://localhost:8082/demo/ingest
     * {
     *   "text": "Refunds are accepted within 30 days of purchase.",
     *   "documentId": "demo-doc-001",
     *   "chunkIndex": 0
     * }
     * </pre>
     *
     * <p>Then query it via {@code /demo/compare?q=refund+policy} to see
     * both approaches return the same result.
     */
    @PostMapping("/ingest")
    public ResponseEntity<Map<String, Object>> ingest(@RequestBody IngestRequest request) {
        log.info("[DemoController] Ingesting text via Spring AI VectorStore");

        springVectorStoreService.store(
                request.text(),
                Map.of(
                        "documentId", request.documentId(),
                        "chunkIndex", String.valueOf(request.chunkIndex()),
                        "source",     "vectorstore-demo"
                )
        );

        return ResponseEntity.ok(Map.of(
                "status",     "stored",
                "approach",   "Spring AI VectorStore",
                "documentId", request.documentId(),
                "note",       "Spring AI called EmbeddingModel + built PointStruct + called Qdrant upsertAsync — all hidden from you",
                "storedAt",   Instant.now().toString()
        ));
    }

    // ── SEARCH: Spring AI VectorStore ─────────────────────────────────────

    /**
     * Searches using Spring AI VectorStore — the high-level abstraction.
     *
     * <p>Try: {@code GET http://localhost:8082/demo/search/spring?q=refund+policy}
     */
    @GetMapping("/search/spring")
    public ResponseEntity<Map<String, Object>> searchSpring(
            @RequestParam("q") String query,
            @RequestParam(value = "topK", defaultValue = "5") int topK) {

        log.info("[DemoController] Spring AI VectorStore search: '{}'", query);

        long start   = System.currentTimeMillis();
        List<SearchResult> results = springVectorStoreService.search(query, topK);
        long latency = System.currentTimeMillis() - start;

        return ResponseEntity.ok(Map.of(
                "approach",    "Spring AI VectorStore",
                "query",       query,
                "results",     results,
                "resultCount", results.size(),
                "latencyMs",   latency,
                "whatHappened", "vectorStore.similaritySearch() called EmbeddingModel + built SearchPoints + called Qdrant + mapped ScoredPoint→Document — all hidden",
                "searchedAt",  Instant.now().toString()
        ));
    }

    // ── SEARCH: Raw gRPC ──────────────────────────────────────────────────

    /**
     * Searches using the raw Qdrant gRPC client — the explicit approach
     * you already understand from retrieval-service.
     *
     * <p>Try: {@code GET http://localhost:8082/demo/search/raw?q=refund+policy}
     */
    @GetMapping("/search/raw")
    public ResponseEntity<Map<String, Object>> searchRaw(
            @RequestParam("q") String query,
            @RequestParam(value = "topK", defaultValue = "5") int topK) throws Exception {

        log.info("[DemoController] Raw gRPC search: '{}'", query);

        long start   = System.currentTimeMillis();
        List<SearchResult> results = rawGrpcSearchService.search(query, topK);
        long latency = System.currentTimeMillis() - start;

        return ResponseEntity.ok(Map.of(
                "approach",    "Raw Qdrant gRPC client",
                "query",       query,
                "results",     results,
                "resultCount", results.size(),
                "latencyMs",   latency,
                "whatHappened", "embeddingModel.embed() → Double→Float → SearchPoints.newBuilder() → QdrantClient.searchAsync() → ScoredPoint→SearchResult — all explicit",
                "searchedAt",  Instant.now().toString()
        ));
    }

    // ── COMPARE ───────────────────────────────────────────────────────────

    /**
     * The key endpoint — runs BOTH approaches with the same query and
     * returns the results side-by-side so you can verify they are identical.
     *
     * <p>Try: {@code GET http://localhost:8082/demo/compare?q=refund+policy}
     *
     * <p>Response shape:
     * <pre>
     * {
     *   "query": "refund policy",
     *   "springAiVectorStore": {
     *     "results": [...],
     *     "latencyMs": 45,
     *     "linesOfCode": 4
     *   },
     *   "rawGrpcClient": {
     *     "results": [...],
     *     "latencyMs": 42,
     *     "linesOfCode": 20
     *   },
     *   "resultCountMatch": true,    ← proves both return same number of results
     *   "firstResultMatch": true,    ← proves top result is the same document
     *   "lesson": "..."
     * }
     * </pre>
     */
    @GetMapping("/compare")
    public ResponseEntity<Map<String, Object>> compare(
            @RequestParam("q") String query,
            @RequestParam(value = "topK", defaultValue = "5") int topK) throws Exception {

        log.info("[DemoController] Running comparison for query='{}'", query);

        // ── Spring AI VectorStore ──────────────────────────────────────────
        long springStart   = System.currentTimeMillis();
        List<SearchResult> springResults = springVectorStoreService.search(query, topK);
        long springLatency = System.currentTimeMillis() - springStart;

        // ── Raw gRPC client ────────────────────────────────────────────────
        long rawStart   = System.currentTimeMillis();
        List<SearchResult> rawResults = rawGrpcSearchService.search(query, topK);
        long rawLatency = System.currentTimeMillis() - rawStart;

        // ── Compare ────────────────────────────────────────────────────────
        boolean countMatch = springResults.size() == rawResults.size();

        boolean firstResultMatch = false;
        if (!springResults.isEmpty() && !rawResults.isEmpty()) {
            firstResultMatch = springResults.get(0).documentId()
                    .equals(rawResults.get(0).documentId());
        }

        return ResponseEntity.ok(Map.of(
                "query",   query,

                // Spring AI VectorStore results
                "springAiVectorStore", Map.of(
                        "results",    springResults,
                        "latencyMs",  springLatency,
                        "resultCount", springResults.size(),
                        "linesOfCodeForSearch", 4,
                        "approach", "vectorStore.similaritySearch(SearchRequest.query(q).withTopK(k))"
                ),

                // Raw gRPC results
                "rawGrpcClient", Map.of(
                        "results",    rawResults,
                        "latencyMs",  rawLatency,
                        "resultCount", rawResults.size(),
                        "linesOfCodeForSearch", 20,
                        "approach", "embeddingModel.embed() + SearchPoints.newBuilder() + QdrantClient.searchAsync()"
                ),

                // Comparison verdict
                "resultCountMatch",  countMatch,
                "firstResultMatch",  firstResultMatch,
                "comparedAt",        Instant.now().toString(),

                // The lesson
                "lesson", """
                        Both approaches hit the same Qdrant collection and return the same results.
                        Spring AI VectorStore hides: embedding call, type conversion (Double→Float),
                        gRPC request building, and ScoredPoint→Document mapping.
                        Raw gRPC gives you full visibility and control over all of those steps.
                        You understand what VectorStore hides because you wrote it yourself
                        in QdrantVectorService and RetrievalService.
                        """
        ));
    }

    // ── Inner request record ───────────────────────────────────────────────

    /**
     * Request body for {@code POST /demo/ingest}.
     *
     * @param text        the chunk text to embed and store
     * @param documentId  identifier for the source document
     * @param chunkIndex  zero-based position within the document
     */
    public record IngestRequest(
            String text,
            String documentId,
            int    chunkIndex
    ) {}
}
