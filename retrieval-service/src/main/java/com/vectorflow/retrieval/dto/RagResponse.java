package com.vectorflow.retrieval.dto;

import com.vectorflow.common.model.SearchResult;

import java.time.Instant;
import java.util.List;

/**
 * HTTP response envelope for the LangGraph RAG endpoint.
 *
 * <p>Returns not just the final answer, but the full execution trace of the
 * Self-RAG graph so you can see exactly what happened at every step:
 *
 * <ul>
 *   <li>{@code answer}          — LLM-generated answer (or fallback message)</li>
 *   <li>{@code retrievedCount}  — total chunks fetched from Qdrant</li>
 *   <li>{@code relevantCount}   — chunks that passed the GradeNode LLM grader</li>
 *   <li>{@code relevantChunks}  — the actual chunks used as context for generation</li>
 *   <li>{@code gradeDecision}   — Conditional Edge 1: {@code "generate"} or
 *                                 {@code "no_relevant_docs"}</li>
 *   <li>{@code reflectDecision} — Conditional Edge 2: {@code "good"} (answered on
 *                                 this loop) or {@code "retry"} (last loop triggered retry)</li>
 *   <li>{@code retryCount}      — how many times the loop cycled back
 *                                 (0 = answered on first attempt)</li>
 *   <li>{@code rewrittenQuery}  — the smarter query used in the last retry loop
 *                                 ({@code null} if no retry happened)</li>
 * </ul>
 *
 * @param query           The original user question.
 * @param answer          Final LLM-generated answer.
 * @param retrievedCount  Number of chunks fetched from Qdrant.
 * @param relevantCount   Number of chunks that passed relevance grading.
 * @param gradeDecision   Conditional Edge 1 routing decision from GradeNode.
 * @param relevantChunks  Chunks used as context for the LLM generation step.
 * @param reflectDecision Conditional Edge 2 routing decision from ReflectNode.
 * @param retryCount      Number of retry loops that executed (0 = first try succeeded).
 * @param rewrittenQuery  Rewritten query from QueryRewriteNode on the last retry
 *                        ({@code null} if the graph never retried).
 * @param answeredAt      Wall-clock time the graph completed.
 */
public record RagResponse(
        String             query,
        String             answer,
        int                retrievedCount,
        int                relevantCount,
        String             gradeDecision,
        List<SearchResult> relevantChunks,

        // ── Self-RAG retry loop trace fields (added in v2) ────────────────
        String             reflectDecision,
        int                retryCount,
        String             rewrittenQuery,

        Instant            answeredAt
) {

    /**
     * Convenience factory — builds the full response from a completed
     * {@link com.vectorflow.retrieval.langgraph.GraphState}.
     *
     * <p>All retry-loop fields ({@code reflectDecision}, {@code retryCount},
     * {@code rewrittenQuery}) are passed through from state so the caller
     * can inspect the full execution trace.
     */
    public static RagResponse of(
            String             query,
            String             answer,
            int                retrievedCount,
            int                relevantCount,
            String             gradeDecision,
            List<SearchResult> relevantChunks,
            String             reflectDecision,
            int                retryCount,
            String             rewrittenQuery) {

        return new RagResponse(
                query,
                answer,
                retrievedCount,
                relevantCount,
                gradeDecision,
                relevantChunks,
                reflectDecision,
                retryCount,
                rewrittenQuery,
                Instant.now()
        );
    }
}
