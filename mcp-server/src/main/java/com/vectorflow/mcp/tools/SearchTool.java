package com.vectorflow.mcp.tools;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vectorflow.common.model.SearchRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.List;
import java.util.Map;

/**
 * MCP Tool: {@code search_documents}
 *
 * <p>Performs plain semantic nearest-neighbour search against Qdrant via the
 * retrieval-service REST API. Returns the top-K most similar document chunks
 * with their text, score, and metadata.
 *
 * <p>Use this when you want <em>fast retrieval</em> without LLM reranking.
 * For a full RAG answer use {@link RagTool} instead.
 *
 * <h3>MCP Tool JSON Schema</h3>
 * <pre>
 * {
 *   "query":     "string — natural-language search query",
 *   "topK":      "integer (1-50, default 5) — number of results",
 *   "threshold": "number (0.0-1.0, default 0.70) — min cosine similarity"
 * }
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SearchTool {

    private final WebClient.Builder webClientBuilder;
    private final ObjectMapper      objectMapper;

    @Value("${vectorflow.retrieval.base-url:http://localhost:8081}")
    private String retrievalBaseUrl;

    public McpServerFeatures.SyncToolSpecification toolSpecification() {
        // ── MCP Tool schema (JSON Schema draft-07) ─────────────────────────
        var schema = McpSchema.JsonSchema.builder()
                .type("object")
                .properties(Map.of(
                        "query", Map.of(
                                "type", "string",
                                "description", "Natural-language search query to embed and search against the knowledge base."),
                        "topK", Map.of(
                                "type", "integer",
                                "description", "Number of nearest-neighbour results to return (1-50).",
                                "default", 5,
                                "minimum", 1,
                                "maximum", 50),
                        "threshold", Map.of(
                                "type", "number",
                                "description", "Minimum cosine similarity score filter (0.0-1.0). Results below this are excluded.",
                                "default", 0.70,
                                "minimum", 0.0,
                                "maximum", 1.0)
                ))
                .required(List.of("query"))
                .build();

        // ── Tool definition ────────────────────────────────────────────────
        var toolDef = McpSchema.Tool.builder()
                .name("search_documents")
                .description("Search VectorFlow's knowledge base using semantic similarity. " +
                "Returns the most relevant document chunks for a given query. " +
                "Use this for factual retrieval. For a synthesised answer use ask_knowledge_base.")
                .inputSchema(schema)
                .build();

        // ── Handler ────────────────────────────────────────────────────────
        return new McpServerFeatures.SyncToolSpecification(toolDef, this::handle);
    }

    @SuppressWarnings("unchecked")
    private McpSchema.CallToolResult handle(McpSyncServerExchange exchange,
                                            McpSchema.CallToolRequest request) {
        Map<String, Object> args = request.arguments() != null ? request.arguments() : Map.of();
        String query     = (String) args.getOrDefault("query", "");
        int    topK      = ((Number) args.getOrDefault("topK", 5)).intValue();
        double threshold = ((Number) args.getOrDefault("threshold", 0.70)).doubleValue();

        log.info("[SearchTool] query='{}' topK={} threshold={}", query, topK, threshold);

        try {
            // Retrieval service returns a SearchResponse envelope:
            // { "query": "...", "results": [...], "totalHits": N, "searchedAt": "..." }
            // retrieval-service is NOT on our classpath so we deserialize into a raw Map.
            String responseBody = webClientBuilder
                    .baseUrl(retrievalBaseUrl)
                    .build()
                    .post()
                    .uri("/api/v1/search")
                    .bodyValue(new SearchRequest(query, topK, threshold))
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();

            if (responseBody == null) {
                return McpSchema.CallToolResult.builder()
                        .addTextContent("Search service returned no response.")
                        .isError(true)
                        .build();
            }

            Map<String, Object> envelope = objectMapper.readValue(
                    responseBody, new TypeReference<Map<String, Object>>() {});

            @SuppressWarnings("unchecked")
            List<Map<String, Object>> rawResults =
                    (List<Map<String, Object>>) envelope.getOrDefault("results", List.of());

            if (rawResults.isEmpty()) {
                return McpSchema.CallToolResult.builder()
                        .addTextContent("No results found for query: \"" + query + "\"")
                        .isError(false)
                        .build();
            }

            // Format results as human-readable text for the LLM
            StringBuilder sb = new StringBuilder();
            sb.append("Found ").append(rawResults.size()).append(" result(s) for: \"").append(query).append("\"\n\n");
            for (int i = 0; i < rawResults.size(); i++) {
                Map<String, Object> r = rawResults.get(i);
                sb.append("--- Result ").append(i + 1).append(" ---\n");
                sb.append("Document ID : ").append(r.get("documentId")).append("\n");
                sb.append("Chunk Index : ").append(r.get("chunkIndex")).append("\n");
                sb.append("Score       : ").append(String.format("%.4f", ((Number) r.get("score")).doubleValue())).append("\n");
                sb.append("Text        :\n").append(r.get("chunkText")).append("\n\n");
            }

            return McpSchema.CallToolResult.builder()
                    .addTextContent(sb.toString())
                    .isError(false)
                    .build();

        } catch (Exception ex) {
            log.error("[SearchTool] Failed to call retrieval-service", ex);
            return McpSchema.CallToolResult.builder()
                    .addTextContent("Error calling retrieval service: " + ex.getMessage())
                    .isError(true)
                    .build();
        }
    }
}
