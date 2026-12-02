package com.vectorflow.retrieval.langgraph.nodes;

import com.vectorflow.common.model.SearchRequest;
import com.vectorflow.common.model.SearchResult;
import com.vectorflow.retrieval.langgraph.GraphNode;
import com.vectorflow.retrieval.langgraph.GraphState;
import com.vectorflow.retrieval.service.RetrievalService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * LangGraph <strong>Retrieve Node</strong>.
 *
 * <p>This is the first node in the RAG graph. Its sole responsibility is to
 * embed the user query and fetch the most similar chunks from Qdrant by
 * delegating to the existing {@link RetrievalService} — no code is duplicated.
 *
 * <p>LangGraph concept — <strong>Node</strong>:
 * Each node does one focused job. This node answers the question
 * <em>"What documents are relevant to the user's query?"</em>.
 * It writes the retrieved chunks into the shared {@link GraphState}
 * so the next node (Grader) can read them.
 *
 * <pre>
 *   [START] → [RagNode] → [GradeNode] → ...
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RagNode implements GraphNode {

    /** Reuses the already-wired retrieval service — no duplication. */
    private final RetrievalService retrievalService;

    /**
     * Embeds the active query and fetches top-K chunks from Qdrant.
     *
     * <p>Uses {@link GraphState#activeQuery()} instead of the raw {@code query}
     * field — on a retry loop this transparently picks up the rewritten query
     * produced by {@link QueryRewriteNode}, with no change needed here.
     *
     * @param state current graph state (must have a non-null {@code query})
     * @return updated state with {@code retrievedChunks} populated
     */
    @Override
    public GraphState execute(GraphState state) throws Exception {
        // activeQuery() returns rewrittenQuery if available, else original query.
        // This is what makes the retry loop smarter — same node, better input.
        String queryToUse = state.activeQuery();
        log.info("[RagNode] Retrieving chunks for query='{}' (retryCount={})",
                queryToUse, state.retryCount());

        SearchRequest request = new SearchRequest(
                queryToUse,
                state.topK(),
                state.scoreThreshold()
        );

        List<SearchResult> chunks = retrievalService.search(request);

        log.info("[RagNode] Retrieved {} chunk(s) from Qdrant", chunks.size());

        // Write retrieved chunks into state; leave everything else unchanged
        return state.withRetrievedChunks(chunks);
    }
}
