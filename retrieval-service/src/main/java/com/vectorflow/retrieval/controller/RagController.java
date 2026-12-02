package com.vectorflow.retrieval.controller;

import com.vectorflow.retrieval.dto.RagResponse;
import com.vectorflow.retrieval.langgraph.GraphState;
import com.vectorflow.retrieval.langgraph.LangGraphRagPipeline;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

/**
 * REST API for the LangGraph-powered RAG pipeline.
 *
 * <p>This controller sits on top of the existing {@link RetrievalController}
 * (which does plain vector search). The difference here is that the query
 * goes through a <em>multi-step graph</em>:
 *
 * <pre>
 *   Retrieve → Grade → (conditional edge) → Generate (or fallback)
 * </pre>
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code POST /api/v1/rag/ask} — full RAG with configurable params</li>
 *   <li>{@code GET  /api/v1/rag/ask?q=...} — quick ask via query param</li>
 * </ul>
 *
 * <p>The response includes not only the final answer but also the intermediate
 * graph data (retrieved chunks, graded chunks, edge decision) so you can see
 * exactly how the graph reached its conclusion — great for learning!
 */
@Slf4j
@Validated
@RestController
@RequestMapping("/api/v1/rag")
@RequiredArgsConstructor
public class RagController {

    private final LangGraphRagPipeline pipeline;

    /**
     * Full RAG ask via POST body.
     *
     * <pre>
     * POST /api/v1/rag/ask
     * {
     *   "query": "What is the refund policy?",
     *   "topK": 5,
     *   "scoreThreshold": 0.70
     * }
     * </pre>
     */
    @PostMapping("/ask")
    public ResponseEntity<RagResponse> ask(@RequestBody AskRequest request)
            throws Exception {

        log.info("[RagController] POST /ask query='{}' topK={} threshold={}",
                request.query(), request.topK(), request.scoreThreshold());

        GraphState finalState = pipeline.run(
                request.query(),
                request.topK(),
                request.scoreThreshold()
        );

        return ResponseEntity.ok(buildResponse(finalState));
    }

    /**
     * Quick ask via GET — handy for browser / curl testing.
     *
     * <pre>
     * GET /api/v1/rag/ask?q=What+is+the+refund+policy
     * GET /api/v1/rag/ask?q=...&topK=3&threshold=0.65
     * </pre>
     */
    @GetMapping("/ask")
    public ResponseEntity<RagResponse> quickAsk(
            @RequestParam("q")
            @NotBlank String query,

            @RequestParam(value = "topK", defaultValue = "5")
            @Min(1) @Max(50) int topK,

            @RequestParam(value = "threshold", defaultValue = "0.70")
            @Min(0) @Max(1) double threshold)
            throws Exception {

        log.info("[RagController] GET /ask query='{}' topK={} threshold={}",
                query, topK, threshold);

        GraphState finalState = pipeline.run(query, topK, threshold);
        return ResponseEntity.ok(buildResponse(finalState));
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private RagResponse buildResponse(GraphState state) {
        return RagResponse.of(
                state.query(),
                state.answer(),
                state.retrievedChunks().size(),
                state.relevantChunks().size(),
                state.gradeDecision(),
                state.relevantChunks(),
                // ── Self-RAG retry loop trace fields (added in v2) ──────────
                state.reflectDecision(),   // "good" or "retry" from ReflectNode
                state.retryCount(),        // 0 = answered on first attempt
                state.rewrittenQuery()     // null if no retry happened
        );
    }

    /**
     * Request body for the POST endpoint.
     * Using a local record keeps the DTO next to its only consumer.
     */
    public record AskRequest(
            @NotBlank String query,
            @Min(1) @Max(50) int topK,
            @Min(0) @Max(1)  double scoreThreshold
    ) {
        /** Default values when not specified in the body. */
        public AskRequest {
            if (topK == 0)           topK = 5;
            if (scoreThreshold == 0) scoreThreshold = 0.70;
        }
    }
}
