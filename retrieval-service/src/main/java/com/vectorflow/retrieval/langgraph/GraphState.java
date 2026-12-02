package com.vectorflow.retrieval.langgraph;

import com.vectorflow.common.model.SearchResult;

import java.util.List;

/**
 * Shared state object that flows through every node of the LangGraph RAG pipeline.
 *
 * <p>LangGraph concept — <strong>State</strong>:
 * In LangGraph each node reads from and writes to a shared state object.
 * The graph passes this same object from node to node, accumulating information
 * as it moves through the pipeline (retrieval → grading → generation → reflection).
 *
 * <p>Because Java records are immutable, every node returns a <em>new</em>
 * {@code GraphState} with updated fields using the wither-style helpers below.
 * This mirrors Python LangGraph where state is a TypedDict that gets partially
 * updated at each node — you never mutate it in place.
 *
 * <h2>Field lifecycle — which node fills what</h2>
 * <pre>
 *
 *   Field              Filled by          Read by
 *   ─────────────────────────────────────────────────────────
 *   query              caller (initial)   RagNode, ReflectNode, QueryRewriteNode
 *   topK               caller (initial)   RagNode
 *   scoreThreshold     caller (initial)   RagNode
 *   retrievedChunks    RagNode            GradeNode
 *   relevantChunks     GradeNode          GenerateNode
 *   gradeDecision      GradeNode          LangGraphRagPipeline (conditional edge 1)
 *   answer             GenerateNode       ReflectNode, caller
 *   reflectDecision    ReflectNode        LangGraphRagPipeline (conditional edge 2)
 *   rewrittenQuery     QueryRewriteNode   RagNode (on next loop iteration)
 *   retryCount         pipeline loop      LangGraphRagPipeline (loop guard)
 *   maxRetries         caller (initial)   LangGraphRagPipeline (loop guard)
 *
 * </pre>
 *
 * @param query           The original user question.
 * @param retrievedChunks Raw chunks from Qdrant (populated by {@link nodes.RagNode}).
 * @param relevantChunks  Chunks that passed the relevance-grading step
 *                        (populated by {@link nodes.GradeNode}).
 * @param answer          LLM-generated answer for the current loop iteration
 *                        (populated by {@link nodes.GenerateNode}).
 * @param gradeDecision   Routing decision after grading — conditional edge 1:
 *                        {@code "generate"} or {@code "no_relevant_docs"}.
 * @param topK            How many chunks to retrieve from Qdrant.
 * @param scoreThreshold  Minimum cosine similarity to include a chunk.
 *
 * ── NEW fields added for the Self-RAG retry loop ──────────────────────────
 *
 * @param reflectDecision  Routing decision written by {@link nodes.ReflectNode}
 *                         after it judges the generated answer — conditional edge 2:
 *                         {@code "good"}  → answer is satisfactory → go to END.
 *                         {@code "retry"} → answer is weak/incomplete → loop back.
 * @param rewrittenQuery   A smarter version of the user's query produced by
 *                         {@link nodes.QueryRewriteNode} when a retry is triggered.
 *                         RagNode uses this instead of the original query on retry loops.
 * @param retryCount       How many retry loops have completed so far (starts at 0).
 *                         Incremented by the pipeline after each retry cycle.
 * @param maxRetries       Hard ceiling on retry loops to prevent infinite cycles
 *                         (default 2, so the graph runs at most 3 times total).
 */
public record GraphState(
        String             query,
        List<SearchResult> retrievedChunks,
        List<SearchResult> relevantChunks,
        String             answer,
        String             gradeDecision,
        int                topK,
        double             scoreThreshold,

        // ── Self-RAG retry loop fields (added in v2) ──────────────────────
        String             reflectDecision,
        String             rewrittenQuery,
        int                retryCount,
        int                maxRetries
) {

    // ── Convenience factory for the initial state ─────────────────────────

    /**
     * Creates the initial state before the graph starts.
     * All intermediate fields are null / empty / zero until nodes populate them.
     *
     * <p>Default {@code maxRetries = 2} means the graph will attempt the full
     * Retrieve → Grade → Generate → Reflect loop up to 3 times total
     * (1 original run + 2 retries) before giving up.
     */
    public static GraphState initial(String query, int topK, double scoreThreshold) {
        return new GraphState(
                query,
                List.of(),   // retrievedChunks — empty until RagNode runs
                List.of(),   // relevantChunks  — empty until GradeNode runs
                null,        // answer          — null until GenerateNode runs
                null,        // gradeDecision   — null until GradeNode runs
                topK,
                scoreThreshold,
                null,        // reflectDecision — null until ReflectNode runs
                null,        // rewrittenQuery  — null until QueryRewriteNode runs
                0,           // retryCount      — starts at zero
                2            // maxRetries      — allow up to 2 retries (3 total attempts)
        );
    }

    // ── Wither-style "copy with one field changed" helpers ────────────────
    //
    // Every helper passes ALL existing fields through, changing only the one
    // it owns. This is the Java equivalent of Python LangGraph's reducer pattern
    // where each node only "touches" the keys it cares about.

    public GraphState withRetrievedChunks(List<SearchResult> chunks) {
        return new GraphState(query, chunks, relevantChunks, answer, gradeDecision,
                topK, scoreThreshold, reflectDecision, rewrittenQuery, retryCount, maxRetries);
    }

    public GraphState withRelevantChunks(List<SearchResult> chunks) {
        return new GraphState(query, retrievedChunks, chunks, answer, gradeDecision,
                topK, scoreThreshold, reflectDecision, rewrittenQuery, retryCount, maxRetries);
    }

    public GraphState withAnswer(String answer) {
        return new GraphState(query, retrievedChunks, relevantChunks, answer, gradeDecision,
                topK, scoreThreshold, reflectDecision, rewrittenQuery, retryCount, maxRetries);
    }

    public GraphState withGradeDecision(String decision) {
        return new GraphState(query, retrievedChunks, relevantChunks, answer, decision,
                topK, scoreThreshold, reflectDecision, rewrittenQuery, retryCount, maxRetries);
    }

    // ── New wither helpers for the Self-RAG retry loop ────────────────────

    /**
     * Written by {@link nodes.ReflectNode}: {@code "good"} or {@code "retry"}.
     * The pipeline's second conditional edge reads this to decide whether to loop.
     */
    public GraphState withReflectDecision(String decision) {
        return new GraphState(query, retrievedChunks, relevantChunks, answer, gradeDecision,
                topK, scoreThreshold, decision, rewrittenQuery, retryCount, maxRetries);
    }

    /**
     * Written by {@link nodes.QueryRewriteNode}: a smarter reformulation of the
     * original query to broaden or sharpen the next retrieval attempt.
     */
    public GraphState withRewrittenQuery(String rewrittenQuery) {
        return new GraphState(query, retrievedChunks, relevantChunks, answer, gradeDecision,
                topK, scoreThreshold, reflectDecision, rewrittenQuery, retryCount, maxRetries);
    }

    /**
     * Increments the retry counter by 1.
     * Called by the pipeline each time the loop cycles back to RagNode.
     */
    public GraphState withIncrementedRetryCount() {
        return new GraphState(query, retrievedChunks, relevantChunks, answer, gradeDecision,
                topK, scoreThreshold, reflectDecision, rewrittenQuery, retryCount + 1, maxRetries);
    }

    // ── Convenience query helper ───────────────────────────────────────────

    /**
     * Returns the best available query for the next retrieval attempt.
     * On a retry loop, {@link nodes.QueryRewriteNode} will have set
     * {@code rewrittenQuery} — we use that instead of the original.
     *
     * <p>This keeps RagNode simple: it just calls {@code state.activeQuery()}
     * without needing to know whether a rewrite happened.
     */
    public String activeQuery() {
        return (rewrittenQuery != null && !rewrittenQuery.isBlank())
                ? rewrittenQuery
                : query;
    }
}
