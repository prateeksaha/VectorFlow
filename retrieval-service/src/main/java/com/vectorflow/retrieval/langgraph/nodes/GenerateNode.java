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
import java.util.stream.Collectors;

/**
 * LangGraph <strong>Generate Node</strong>.
 *
 * <p>This is the final node in the happy-path of the RAG graph.
 * It receives the <em>graded-relevant</em> chunks from {@link GradeNode}
 * and uses the Ollama LLM to synthesise a final answer to the user's question.
 *
 * <p>LangGraph concept — <strong>Node</strong>:
 * Like all nodes, GenerateNode reads state, does work (LLM call), and writes
 * back to state. It only runs when {@code GradeNode} set
 * {@code gradeDecision = "generate"}.
 *
 * <pre>
 *   [GradeNode] ──(generate)──→ [GenerateNode] → [END]
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GenerateNode implements GraphNode {

    /** Ollama chat model injected by Spring AI autoconfiguration. */
    private final ChatModel chatModel;

    /**
     * Builds a RAG prompt from the relevant chunks and calls the LLM.
     *
     * @param state state after {@link GradeNode} — must have {@code relevantChunks}
     * @return updated state with {@code answer} set
     */
    @Override
    public GraphState execute(GraphState state) throws Exception {
        List<SearchResult> chunks = state.relevantChunks();

        log.info("[GenerateNode] Generating answer from {} relevant chunk(s) for query='{}'",
                chunks.size(), state.query());

        // Build the context block from all relevant chunks
        String context = chunks.stream()
                .map(c -> "[Doc: %s, Chunk: %d]\n%s".formatted(
                        c.documentId(), c.chunkIndex(), c.chunkText()))
                .collect(Collectors.joining("\n\n---\n\n"));

        // Classic RAG prompt — ground the LLM strictly in the retrieved context
        String prompt = """
                You are a helpful assistant. Answer the user's question using ONLY
                the provided context. If the context does not contain enough
                information, say "I don't have enough information to answer that."
                
                Context:
                %s
                
                Question: %s
                
                Answer:
                """.formatted(context, state.query());

        String answer = chatModel.call(new Prompt(prompt))
                .getResult()
                .getOutput()
                .getContent()   // Spring AI 1.0.0-M1: AssistantMessage.getContent()
                .trim();

        log.info("[GenerateNode] Answer generated ({} chars)", answer.length());

        return state.withAnswer(answer);
    }
}
