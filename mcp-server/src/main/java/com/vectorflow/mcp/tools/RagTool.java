package com.vectorflow.mcp.tools;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.util.UriComponentsBuilder;

import java.util.List;
import java.util.Map;

/**
 * MCP Tool: {@code ask_knowledge_base}
 *
 * <p>Runs the full Self-RAG LangGraph pipeline via the retrieval-service REST API
 * and returns the synthesised answer plus execution trace.
 *
 * <p>Internally the pipeline runs: Retrieve → Grade → Generate → Reflect →
 * (optionally) QueryRewrite → loop back up to maxRetries times.
 *
 * <h3>MCP Tool JSON Schema</h3>
 * <pre>
 * {
 *   "question":  "string — the natural-language question",
 *   "topK":      "integer (1-50, default 5)",
 *   "threshold": "number  (0.0-1.0, default 0.70)"
 * }
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RagTool {

    private final WebClient.Builder webClientBuilder;
    private final ObjectMapper objectMapper;

    @Value("${vectorflow.retrieval.base-url:http://localhost:8081}")
    private String retrievalBaseUrl;

    public McpServerFeatures.SyncToolSpecification toolSpecification() {

        var schema = McpSchema.JsonSchema.builder()
                .type("object")
                .properties(Map.of(
                        "question", Map.of(
                                "type", "string",
                                "description", "The natural-language question to answer using the knowledge base."),
                        "topK", Map.of(
                                "type", "integer",
                                "description", "Number of chunks to retrieve per RAG iteration (1-50).",
                                "default", 5),
                        "threshold", Map.of(
                                "type", "number",
                                "description", "Minimum cosine similarity score (0.0-1.0).",
                                "default", 0.70)
                ))
                .required(List.of("question"))
                .build();

        var toolDef = McpSchema.Tool.builder()
                .name("ask_knowledge_base")
                .description("Ask a question and get a synthesised answer from VectorFlow's Self-RAG pipeline "
                + "(Retrieve -> Grade -> Generate -> Reflect -> optional QueryRewrite loop). "
                + "Returns the final answer plus a full execution trace. "
                + "Use search_documents when you just need raw retrieval.")
                .inputSchema(schema)
                .build();

        return new McpServerFeatures.SyncToolSpecification(toolDef, this::handle);
    }

    @SuppressWarnings("unchecked")
    private McpSchema.CallToolResult handle(McpSyncServerExchange exchange,
                                            McpSchema.CallToolRequest request) {
        Map<String, Object> args = request.arguments() != null ? request.arguments() : Map.of();
        String question  = (String) args.getOrDefault("question", "");
        int    topK      = ((Number) args.getOrDefault("topK", 5)).intValue();
        double threshold = ((Number) args.getOrDefault("threshold", 0.70)).doubleValue();

        log.info("[RagTool] question='{}' topK={} threshold={}", question, topK, threshold);

        try {
            String uri = UriComponentsBuilder.fromUriString("/api/v1/rag/ask")
                    .queryParam("q", question)
                    .queryParam("topK", topK)
                    .queryParam("threshold", threshold)
                    .build()
                    .toUriString();

            // Use Map to avoid a hard classpath dependency on retrieval-service's RagResponse.
            String responseBody = webClientBuilder
                    .baseUrl(retrievalBaseUrl)
                    .build()
                    .get()
                    .uri(uri)
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();

            if (responseBody == null) {
                return McpSchema.CallToolResult.builder()
                        .addTextContent("RAG pipeline returned no response.")
                        .isError(true)
                        .build();
            }

            Map<String, Object> ragResponse = objectMapper.readValue(
                    responseBody, new TypeReference<Map<String, Object>>() {});

            String answer          = String.valueOf(ragResponse.getOrDefault("answer", "No answer."));
            String gradeDecision   = String.valueOf(ragResponse.getOrDefault("gradeDecision", "unknown"));
            String reflectDecision = String.valueOf(ragResponse.getOrDefault("reflectDecision", "unknown"));
            int    retryCount      = ((Number) ragResponse.getOrDefault("retryCount", 0)).intValue();
            Object rewrittenQuery  = ragResponse.get("rewrittenQuery");
            int    retrievedCount  = ((Number) ragResponse.getOrDefault("retrievedCount", 0)).intValue();
            int    relevantCount   = ((Number) ragResponse.getOrDefault("relevantCount", 0)).intValue();

            StringBuilder sb = new StringBuilder();
            sb.append("**Answer**\n").append(answer).append("\n\n");
            sb.append("---\n**Execution Trace**\n");
            sb.append("- Retrieved chunks : ").append(retrievedCount).append("\n");
            sb.append("- Relevant chunks  : ").append(relevantCount).append("\n");
            sb.append("- Grade decision   : ").append(gradeDecision).append("\n");
            sb.append("- Reflect decision : ").append(reflectDecision).append("\n");
            sb.append("- Retry count      : ").append(retryCount).append("\n");
            if (rewrittenQuery != null && !"null".equals(rewrittenQuery.toString())) {
                sb.append("- Rewritten query  : ").append(rewrittenQuery).append("\n");
            }

            return McpSchema.CallToolResult.builder()
                    .addTextContent(sb.toString())
                    .isError(false)
                    .build();

        } catch (Exception ex) {
            log.error("[RagTool] Failed to call RAG pipeline", ex);
            return McpSchema.CallToolResult.builder()
                    .addTextContent("Error running RAG pipeline: " + ex.getMessage())
                    .isError(true)
                    .build();
        }
    }
}
