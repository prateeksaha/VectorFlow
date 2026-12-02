package com.vectorflow.retrieval.langgraph;

import com.vectorflow.retrieval.langgraph.nodes.GenerateNode;
import com.vectorflow.retrieval.langgraph.nodes.GradeNode;
import com.vectorflow.retrieval.langgraph.nodes.QueryRewriteNode;
import com.vectorflow.retrieval.langgraph.nodes.RagNode;
import com.vectorflow.retrieval.langgraph.nodes.ReflectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * LangGraph RAG Pipeline — the <strong>Graph</strong> definition and executor.
 *
 * <p>This class is the heart of the LangGraph integration. It wires together
 * all nodes and edges, then runs the graph to completion for each user query.
 *
 * <h2>LangGraph Concepts Demonstrated Here</h2>
 * <ul>
 *   <li><strong>Graph</strong>         — overall pipeline with START and END.</li>
 *   <li><strong>Nodes</strong>         — 5 nodes, each with one focused job:
 *       {@link RagNode}, {@link GradeNode}, {@link GenerateNode},
 *       {@link ReflectNode}, {@link QueryRewriteNode}.</li>
 *   <li><strong>Deterministic Edges</strong> — fixed arrows: START→Rag, Rag→Grade,
 *       Generate→Reflect, Rewrite→Rag (the loop-back).</li>
 *   <li><strong>Conditional Edge 1</strong> — {@link #routeAfterGrade(GraphState)}
 *       reads {@code gradeDecision}: "generate" or "no_relevant_docs".</li>
 *   <li><strong>Conditional Edge 2</strong> — {@link #routeAfterReflect(GraphState)}
 *       reads {@code reflectDecision}: "good" (→ END) or "retry" (→ loop).</li>
 *   <li><strong>Cycle / Loop</strong>  — the graph can go around the
 *       Retrieve→Grade→Generate→Reflect loop up to {@code maxRetries} times,
 *       using a smarter query each time.</li>
 *   <li><strong>State</strong>         — {@link GraphState} is immutable; every
 *       node returns a new copy with its fields updated.</li>
 * </ul>
 *
 * <h2>Full Graph Topology (v2 — with Self-RAG retry loop)</h2>
 * <pre>
 *
 *   [START]
 *      │
 *      ▼
 *   ┌─────────────────────────────────────────────────────────┐
 *   │                   RETRY LOOP                            │
 *   │                                                         │
 *   │  [RagNode]           ← Node 1: embed + retrieve Qdrant  │
 *   │     │                  uses activeQuery() so rewritten   │
 *   │     │                  query is picked up automatically  │
 *   │     ▼                                                   │
 *   │  [GradeNode]         ← Node 2: LLM judges each chunk    │
 *   │     │                                                   │
 *   │     ├─(no_relevant_docs)──────────────────────────────► │ END (fallback)
 *   │     │                          CONDITIONAL EDGE 1       │
 *   │     ▼ (generate)                                        │
 *   │  [GenerateNode]      ← Node 3: LLM synthesises answer   │
 *   │     │                                                   │
 *   │     ▼                                                   │
 *   │  [ReflectNode]       ← Node 4: LLM judges its answer    │
 *   │     │                                                   │
 *   │     ├─(good) ──────────────────────────────────────────► END (success)
 *   │     │                          CONDITIONAL EDGE 2       │
 *   │     ▼ (retry, if retryCount < maxRetries)               │
 *   │  [QueryRewriteNode]  ← Node 5: LLM rewrites the query   │
 *   │     │                  smarter for the next retrieval    │
 *   │     │                                                   │
 *   │     └──── retryCount++ ─────────────────────────────────┘
 *   │                        (loops back to RagNode above)
 *   │
 *   └─── if retryCount >= maxRetries → END (best answer so far)
 *
 * </pre>
 *
 * <p>In Python LangGraph you'd write:
 * <pre>
 *   graph.add_conditional_edges("grade",    routeAfterGrade,   {...})
 *   graph.add_conditional_edges("reflect",  routeAfterReflect, {...})
 *   graph.add_edge("rewrite", "retrieve")   # the cycle back
 * </pre>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class LangGraphRagPipeline {

    // ── Nodes (injected by Spring) ─────────────────────────────────────────
    private final RagNode          ragNode;
    private final GradeNode        gradeNode;
    private final GenerateNode     generateNode;
    private final ReflectNode      reflectNode;      // NEW — judges answer quality
    private final QueryRewriteNode queryRewriteNode; // NEW — rewrites query for retry

    // ── Conditional Edge 1 constants (after GradeNode) ────────────────────
    public static final String EDGE_GENERATE         = "generate";
    public static final String EDGE_NO_RELEVANT_DOCS = "no_relevant_docs";

    // ── Conditional Edge 2 constants (after ReflectNode) ──────────────────
    public static final String EDGE_GOOD  = "good";   // answer accepted → END
    public static final String EDGE_RETRY = "retry";  // answer weak → loop back

    /**
     * Runs the full Self-RAG graph for a single user query.
     *
     * <p>The graph will attempt the full Retrieve → Grade → Generate → Reflect
     * loop up to {@code (1 + maxRetries)} times before returning whatever
     * answer it has. Each retry uses a smarter rewritten query.
     *
     * @param query          the user's natural-language question
     * @param topK           how many Qdrant results to retrieve (1–50)
     * @param scoreThreshold minimum cosine similarity score (0.0–1.0)
     * @return final {@link GraphState} with {@code answer} and full trace data
     */
    public GraphState run(String query, int topK, double scoreThreshold) throws Exception {

        log.info("[Graph] ═══ Starting Self-RAG graph for query='{}' ═══", query);

        // ── START: Build initial state ─────────────────────────────────────
        // All intermediate fields (answer, gradeDecision, etc.) start as null.
        // maxRetries=2 means the loop runs at most 3 times total.
        GraphState state = GraphState.initial(query, topK, scoreThreshold);

        // ══════════════════════════════════════════════════════════════════
        // SELF-RAG RETRY LOOP
        //
        // LangGraph concept — CYCLE:
        // A "cycle" in LangGraph is when a conditional edge points back to an
        // earlier node instead of going forward. This while-loop is the Java
        // equivalent. The state carries all the memory between iterations.
        // ══════════════════════════════════════════════════════════════════
        while (true) {

            log.info("[Graph] ── Loop iteration {} of {} ──────────────────────",
                    state.retryCount() + 1, state.maxRetries() + 1);

            // ── Node 1: Retrieve ──────────────────────────────────────────
            // Deterministic edge: START (or QueryRewriteNode) → RagNode
            // On retry iterations, RagNode.execute() calls state.activeQuery()
            // which returns the rewritten query instead of the original.
            log.info("[Graph] ── Edge: → RagNode");
            state = ragNode.execute(state);

            // ── Node 2: Grade ─────────────────────────────────────────────
            // Deterministic edge: RagNode → GradeNode
            log.info("[Graph] ── Edge: RagNode → GradeNode");
            state = gradeNode.execute(state);

            // ── Conditional Edge 1: GradeNode → ? ────────────────────────
            // "generate"         → at least one chunk passed grading → continue
            // "no_relevant_docs" → nothing relevant found → give up immediately
            String afterGrade = routeAfterGrade(state);
            log.info("[Graph] ── Conditional Edge 1: GradeNode → '{}'", afterGrade);

            if (EDGE_NO_RELEVANT_DOCS.equals(afterGrade)) {
                // No relevant documents found even after potential retries.
                // Write a helpful fallback answer and exit the loop.
                log.info("[Graph] ── No relevant docs found — writing fallback answer");
                state = state.withAnswer(
                        "I could not find any relevant information in the knowledge base " +
                        "to answer your question: \"" + query + "\". " +
                        "Please try rephrasing or ask about a different topic.");
                break; // ← EXIT LOOP
            }

            // ── Node 3: Generate ──────────────────────────────────────────
            // Deterministic edge: GradeNode (generate branch) → GenerateNode
            log.info("[Graph] ── Edge: GradeNode → GenerateNode");
            state = generateNode.execute(state);

            // ── Node 4: Reflect ───────────────────────────────────────────
            // Deterministic edge: GenerateNode → ReflectNode (NEW in v2)
            // ReflectNode asks the LLM: "is this answer actually good?"
            log.info("[Graph] ── Edge: GenerateNode → ReflectNode");
            state = reflectNode.execute(state);

            // ── Conditional Edge 2: ReflectNode → ? ──────────────────────
            // "good"  → answer is satisfactory → exit the loop → END
            // "retry" → answer is weak/incomplete → check if we can retry
            String afterReflect = routeAfterReflect(state);
            log.info("[Graph] ── Conditional Edge 2: ReflectNode → '{}'", afterReflect);

            if (EDGE_GOOD.equals(afterReflect)) {
                // Answer accepted — we're done!
                log.info("[Graph] ── Answer accepted by ReflectNode — going to END");
                break; // ← EXIT LOOP (success)
            }

            // ── RETRY branch ──────────────────────────────────────────────
            // ReflectNode said "retry". Check if we have retries left.
            if (state.retryCount() >= state.maxRetries()) {
                // We've used all our retries. Return the best answer we have
                // even though it wasn't rated "good" — it's better than nothing.
                log.warn("[Graph] ── Max retries ({}) reached — returning best available answer",
                        state.maxRetries());
                break; // ← EXIT LOOP (exhausted)
            }

            // ── Node 5: QueryRewrite ──────────────────────────────────────
            // Conditional edge: ReflectNode (retry branch) → QueryRewriteNode (NEW in v2)
            // This is the "loop bridge" node that makes the retry smarter.
            log.info("[Graph] ── Edge: ReflectNode → QueryRewriteNode (retry #{})",
                    state.retryCount() + 1);
            state = queryRewriteNode.execute(state);

            // Increment retry counter before looping back.
            // The while(true) then goes back to Node 1 (RagNode) with:
            //   - state.rewrittenQuery set to the new smarter query
            //   - state.retryCount incremented
            state = state.withIncrementedRetryCount();

            log.info("[Graph] ── Looping back to RagNode with rewritten query: '{}'",
                    state.rewrittenQuery());

        } // ── END of retry loop ─────────────────────────────────────────────

        log.info("[Graph] ═══ Graph complete. retryCount={} answerLength={} ═══",
                state.retryCount(),
                state.answer() != null ? state.answer().length() : 0);

        return state;
    }

    // ══════════════════════════════════════════════════════════════════════
    // CONDITIONAL EDGE ROUTERS
    //
    // LangGraph concept: these are the functions you pass to
    // graph.add_conditional_edges(). They read the state and return a
    // string that names the next node (or END).
    // ══════════════════════════════════════════════════════════════════════

    /**
     * <strong>Conditional Edge 1 — after GradeNode.</strong>
     *
     * <p>Python equivalent:
     * <pre>
     *   graph.add_conditional_edges("grade_node", route_after_grade,
     *       {"generate": "generate_node", "no_relevant_docs": END})
     * </pre>
     *
     * @param state state after GradeNode has set {@code gradeDecision}
     * @return {@code "generate"} or {@code "no_relevant_docs"}
     */
    private String routeAfterGrade(GraphState state) {
        String decision = state.gradeDecision();
        return (decision != null) ? decision : EDGE_GENERATE;
    }

    /**
     * <strong>Conditional Edge 2 — after ReflectNode.</strong>
     *
     * <p>Python equivalent:
     * <pre>
     *   graph.add_conditional_edges("reflect_node", route_after_reflect,
     *       {"good": END, "retry": "rewrite_query_node"})
     * </pre>
     *
     * @param state state after ReflectNode has set {@code reflectDecision}
     * @return {@code "good"} (→ END) or {@code "retry"} (→ QueryRewriteNode)
     */
    private String routeAfterReflect(GraphState state) {
        String decision = state.reflectDecision();
        // Default to "good" if decision wasn't set — prevents infinite loops
        return (decision != null) ? decision : EDGE_GOOD;
    }
}
