package com.vectorflow.retrieval.langgraph.nodes;

import com.vectorflow.retrieval.langgraph.GraphNode;
import com.vectorflow.retrieval.langgraph.GraphState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.stereotype.Component;

/**
 * LangGraph <strong>Query Rewrite Node</strong>.
 *
 * <p>This node runs <em>only</em> on a retry loop, after {@link ReflectNode}
 * decided the answer was not good enough. Its job is to produce a better,
 * semantically richer version of the original query that is more likely to
 * retrieve the right chunks from Qdrant on the next attempt.
 *
 * <p>LangGraph concept — <strong>Node in a cycle</strong>:
 * In Python LangGraph, adding a cycle (a loop back to an earlier node) is
 * what makes an agent different from a simple chain. This node is the
 * "bridge" node that makes the loop productive — without it you'd just
 * be re-running the same retrieval with the same query and getting the
 * same bad result.
 *
 * <p>What it does:
 * <ol>
 *   <li>Reads {@code state.query()} (original) and {@code state.answer()}
 *       (the weak answer from the previous attempt).</li>
 *   <li>Sends both to the LLM asking it to rewrite the query in a way
 *       that is more specific, uses different keywords, or breaks the
 *       question down differently.</li>
 *   <li>Writes the rewritten query to {@code state.rewrittenQuery}.</li>
 *   <li>Returns to the pipeline, which routes back to {@link RagNode}.</li>
 *   <li>{@link RagNode} calls {@code state.activeQuery()} which returns
 *       the rewritten query instead of the original.</li>
 * </ol>
 *
 * <p>In Python LangGraph this would look like:
 * <pre>
 *   def rewrite_query(state):
 *       better_query = llm.invoke(rewrite_prompt(state["query"]))
 *       return {"rewritten_query": better_query}
 *
 *   graph.add_node("rewrite_query", rewrite_query)
 *   graph.add_edge("rewrite_query", "retrieve")  # loop back
 * </pre>
 *
 * <pre>
 *
 *   [ReflectNode] ──(retry)──▶ [QueryRewriteNode]
 *                                      │
 *                              state.rewrittenQuery = "..."
 *                                      │
 *                                      ▼
 *                                  [RagNode]          ← loops back here
 *                              uses activeQuery()
 *                              = rewrittenQuery
 *
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class QueryRewriteNode implements GraphNode {

    /** Same Ollama chat model shared across all nodes. */
    private final ChatModel chatModel;

    /**
     * Rewrites the user's query into a semantically richer version.
     *
     * @param state state after {@link ReflectNode} set {@code reflectDecision = "retry"}
     * @return updated state with {@code rewrittenQuery} set
     */
    @Override
    public GraphState execute(GraphState state) throws Exception {
        String originalQuery = state.query();
        String weakAnswer    = state.answer(); // the answer that wasn't good enough

        log.info("[QueryRewriteNode] Rewriting query for retry #{} — original: '{}'",
                state.retryCount() + 1, originalQuery);

        // ── Build the rewrite prompt ───────────────────────────────────────
        //
        // We give the LLM three things:
        //   1. The original question the user asked
        //   2. The weak/incomplete answer that was generated
        //   3. Clear instructions to produce ONE improved query string only
        //
        // The LLM then produces a richer query that:
        //   - Uses synonyms or related terms the original query missed
        //   - Breaks a compound question into its most important sub-question
        //   - Adds context that might help match better chunks in the vector DB
        String rewritePrompt = """
                You are a search query optimizer for a vector database.

                The user asked this question:
                "%s"

                A retrieval system tried to answer it but produced this weak/incomplete answer:
                "%s"

                This means the vector search did not find the right documents.
                Your task: rewrite the original question as a better search query.

                Rules:
                - Output ONLY the rewritten query, nothing else
                - Use different keywords or synonyms that might match relevant documents
                - Be more specific or break it into the core information need
                - Do NOT answer the question yourself
                - Keep it concise (1-2 sentences max)

                Rewritten query:
                """.formatted(originalQuery, weakAnswer != null ? weakAnswer : "No answer was produced.");

        try {
            String rewrittenQuery = chatModel.call(new Prompt(rewritePrompt))
                    .getResult()
                    .getOutput()
                    .getContent()   // Spring AI 1.0.0-M1: AssistantMessage.getContent()
                    .trim()
                    // Strip any quotes the LLM might wrap around the query
                    .replaceAll("^\"|\"$", "")
                    .replaceAll("^'|'$", "");

            log.info("[QueryRewriteNode] Rewritten query: '{}'", rewrittenQuery);

            return state.withRewrittenQuery(rewrittenQuery);

        } catch (Exception ex) {
            // If rewriting fails, fall back to the original query.
            // The retry will re-run with the same query — not ideal, but
            // better than crashing. The loop guard (maxRetries) will still
            // prevent an infinite loop.
            log.warn("[QueryRewriteNode] Rewrite LLM call failed — keeping original query: {}",
                    ex.getMessage());
            return state.withRewrittenQuery(originalQuery);
        }
    }
}
