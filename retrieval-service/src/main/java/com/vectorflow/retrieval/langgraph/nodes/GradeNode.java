package com.vectorflow.retrieval.langgraph.nodes;

import com.vectorflow.common.model.SearchResult;
import com.vectorflow.retrieval.langgraph.GraphNode;
import com.vectorflow.retrieval.langgraph.GraphState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * LangGraph <strong>Grade Node</strong> (Document Relevance Grader).
 *
 * <p>This node sits between retrieval and generation. It asks the LLM to judge
 * whether each retrieved chunk is actually relevant to the user's question.
 * Irrelevant chunks are filtered out before the answer is generated.
 *
 * <p>LangGraph concept — <strong>Conditional Edge</strong>:
 * After grading, this node sets {@code gradeDecision} in the state to either:
 * <ul>
 *   <li>{@code "generate"}         — at least one chunk is relevant → proceed to GenerateNode</li>
 *   <li>{@code "no_relevant_docs"} — nothing relevant found → skip GenerateNode entirely</li>
 * </ul>
 * The pipeline's router ({@link com.vectorflow.retrieval.langgraph.LangGraphRagPipeline})
 * reads this field to decide which node to execute next — this is the LangGraph
 * <em>conditional edge</em> pattern.
 *
 * <pre>
 *   [RagNode] → [GradeNode] ──(generate)──────────→ [GenerateNode] → [END]
 *                            ──(no_relevant_docs)──→ [END]  (fallback answer)
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GradeNode implements GraphNode {

    /** Ollama chat model (injected via Spring AI autoconfiguration). */
    private final ChatModel chatModel;

    /**
     * Grade each retrieved chunk for relevance, then set the routing decision.
     *
     * @param state state after {@link RagNode} — must have {@code retrievedChunks}
     * @return updated state with {@code relevantChunks} and {@code gradeDecision}
     */
    @Override
    public GraphState execute(GraphState state) throws Exception {
        List<SearchResult> retrieved = state.retrievedChunks();

        if (retrieved.isEmpty()) {
            log.info("[GradeNode] No chunks retrieved — routing to 'no_relevant_docs'");
            return state
                    .withRelevantChunks(List.of())
                    .withGradeDecision("no_relevant_docs");
        }

        log.info("[GradeNode] Grading {} chunk(s) for relevance to query='{}'",
                retrieved.size(), state.query());

        // Ask the LLM to score each chunk independently
        List<SearchResult> relevant = retrieved.stream()
                .filter(chunk -> isRelevant(state.query(), chunk))
                .toList();

        log.info("[GradeNode] {}/{} chunk(s) passed relevance grading",
                relevant.size(), retrieved.size());

        // ── Conditional edge decision ─────────────────────────────────────
        // This is the LangGraph "conditional edge" — we decide WHICH node
        // comes next by writing a string decision into the state.
        String decision = relevant.isEmpty() ? "no_relevant_docs" : "generate";

        return state
                .withRelevantChunks(relevant)
                .withGradeDecision(decision);
    }

    /**
     * Asks the LLM: "Is this chunk relevant to the question?"
     * Returns {@code true} only when the LLM clearly says "yes".
     *
     * <p>The prompt is intentionally terse — a yes/no grader needs
     * minimal tokens and low temperature (defaults to Ollama's default).
     */
    private boolean isRelevant(String query, SearchResult chunk) {
        String prompt = """
                You are a document relevance grader. Answer ONLY "yes" or "no".
                
                Question: %s
                
                Document chunk:
                %s
                
                Is this chunk relevant to answering the question? (yes/no)
                """.formatted(query, chunk.chunkText());

        try {
            String response = chatModel.call(new Prompt(prompt))
                    .getResult()
                    .getOutput()
                    .getContent()   // Spring AI 1.0.0-M1: AssistantMessage.getContent()
                    .trim()
                    .toLowerCase();

            boolean relevant = response.startsWith("yes");
            log.debug("[GradeNode] chunk[doc={} idx={}] → {}", chunk.documentId(),
                    chunk.chunkIndex(), relevant ? "RELEVANT" : "NOT_RELEVANT");
            return relevant;
        } catch (Exception e) {
            // If grading fails for a chunk, assume it's relevant (safe default)
            log.warn("[GradeNode] Grading failed for chunk doc={} idx={} — including by default: {}",
                    chunk.documentId(), chunk.chunkIndex(), e.getMessage());
            return true;
        }
    }
}
