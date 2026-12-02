package com.vectorflow.retrieval.langgraph.nodes;

import com.vectorflow.retrieval.langgraph.GraphNode;
import com.vectorflow.retrieval.langgraph.GraphState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.stereotype.Component;

/**
 * LangGraph <strong>Reflect Node</strong> — Self-RAG Answer Quality Judge.
 *
 * <p>This is the node that enables the <em>retry loop</em>. After
 * {@link GenerateNode} produces an answer, this node acts as a critic:
 * it asks the same LLM to read the answer and decide whether it actually
 * answered the user's question, or whether it just said "I don't know."
 *
 * <p>LangGraph concept — <strong>Conditional Edge (2nd one)</strong>:
 * This node sets {@code reflectDecision} in the state, which the pipeline
 * reads as a second conditional edge after generation:
 * <ul>
 *   <li>{@code "good"}  → answer is satisfactory → pipeline routes to END.</li>
 *   <li>{@code "retry"} → answer is weak/incomplete → pipeline routes to
 *       {@link QueryRewriteNode} to sharpen the query and loop back.</li>
 * </ul>
 *
 * <p>This is exactly the pattern called <strong>Self-RAG</strong> or
 * <strong>Corrective RAG (CRAG)</strong> in the LangGraph literature:
 * the agent reflects on its own output and decides whether to try again.
 *
 * <p>In Python LangGraph this would look like:
 * <pre>
 *   def reflect(state) -> Literal["good", "retry"]:
 *       answer = state["answer"]
 *       query  = state["query"]
 *       # ask LLM to judge...
 *       return "good" if satisfied else "retry"
 *
 *   graph.add_conditional_edges("generate_node", reflect,
 *       {"good": END, "retry": "rewrite_query_node"})
 * </pre>
 *
 * <pre>
 *
 *   [GenerateNode]
 *         │
 *         ▼
 *   [ReflectNode]  ── reflectDecision ──┐
 *         │                             │
 *         ├── "good"  ─────────────▶  [END]
 *         │
 *         └── "retry" ─────────────▶  [QueryRewriteNode] ──▶ [RagNode] (loop)
 *
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReflectNode implements GraphNode {

    // ── Decision constants — mirrors LangGraph string-based edge routing ──
    public static final String DECISION_GOOD  = "good";
    public static final String DECISION_RETRY = "retry";

    /** Same Ollama chat model used by GradeNode and GenerateNode. */
    private final ChatModel chatModel;

    /**
     * Judges the quality of the generated answer.
     *
     * <p>Reads {@code state.answer()} and {@code state.query()}, asks the LLM
     * to evaluate whether the answer is substantive, then writes
     * {@code "good"} or {@code "retry"} to {@code state.reflectDecision}.
     *
     * @param state state after {@link GenerateNode} — must have {@code answer}
     * @return updated state with {@code reflectDecision} set
     */
    @Override
    public GraphState execute(GraphState state) throws Exception {
        String answer = state.answer();
        String query  = state.query();

        log.info("[ReflectNode] Judging answer quality for query='{}' (retryCount={})",
                query, state.retryCount());

        // ── Safety guard: if there is no answer yet, force a retry ────────
        if (answer == null || answer.isBlank()) {
            log.warn("[ReflectNode] Answer is blank — forcing retry");
            return state.withReflectDecision(DECISION_RETRY);
        }

        // ── Ask the LLM to judge its own answer ───────────────────────────
        //
        // The prompt is intentionally simple and strict:
        //   - We only want "yes" or "no"
        //   - "yes" → answer is good   → reflectDecision = "good"
        //   - "no"  → answer is weak   → reflectDecision = "retry"
        //
        // Key signal we look for: did the LLM say "I don't know" / "I don't
        // have enough information"? If so, that means the retrieved context
        // was insufficient and we should retry with a different query.
        String judgementPrompt = """
                You are an answer quality evaluator. Answer ONLY "yes" or "no".

                Original question: %s

                Generated answer: %s

                Does this answer actually address the question with specific information?
                Answer "no" if the answer says things like "I don't know",
                "I don't have enough information", or is vague and unhelpful.
                Answer "yes" only if the answer contains real, specific information
                that directly answers the question.

                (yes/no)
                """.formatted(query, answer);

        try {
            String judgement = chatModel.call(new Prompt(judgementPrompt))
                    .getResult()
                    .getOutput()
                    .getContent()   // Spring AI 1.0.0-M1: AssistantMessage.getContent()
                    .trim()
                    .toLowerCase();

            // "yes" → good answer, "no" (or anything else) → retry
            String decision = judgement.startsWith("yes") ? DECISION_GOOD : DECISION_RETRY;

            log.info("[ReflectNode] Answer judged as '{}' (raw LLM output: '{}')",
                    decision, judgement);

            return state.withReflectDecision(decision);

        } catch (Exception ex) {
            // If reflection itself fails, play it safe and accept the answer
            // rather than looping forever on a broken LLM call.
            log.warn("[ReflectNode] Reflection LLM call failed — defaulting to 'good': {}",
                    ex.getMessage());
            return state.withReflectDecision(DECISION_GOOD);
        }
    }
}
