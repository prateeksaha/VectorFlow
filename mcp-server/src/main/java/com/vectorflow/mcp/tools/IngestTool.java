package com.vectorflow.mcp.tools;

import com.vectorflow.common.event.DocumentIngestEvent;
import com.vectorflow.mcp.service.McpKafkaGateway;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * MCP Tool: {@code ingest_document}
 *
 * <p>Publishes a Kafka {@code UPSERT} event to the {@code document-ingest} topic.
 * The ingestion-service consumer picks it up, chunks the text, embeds each chunk
 * with the configured model, and upserts the vectors into Qdrant.
 *
 * <p>This tool is <em>asynchronous by design</em> — it returns immediately after
 * publishing the Kafka message. Use {@code get_ingestion_status} to verify that
 * the document has been fully indexed.
 *
 * <h3>MCP Tool JSON Schema</h3>
 * <pre>
 * {
 *   "id":    "string — stable unique document identifier",
 *   "title": "string — human-readable title",
 *   "text":  "string — raw document content"
 * }
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IngestTool {

    private final McpKafkaGateway kafkaGateway;

    @Value("${spring.ai.ollama.embedding.model:nomic-embed-text}")
    private String embeddingModel;

    public McpServerFeatures.SyncToolSpecification toolSpecification() {

        var schema = McpSchema.JsonSchema.builder()
                .type("object")
                .properties(Map.of(
                        "id", Map.of(
                                "type", "string",
                                "description", "Stable, globally unique document identifier used as idempotency key."),
                        "title", Map.of(
                                "type", "string",
                                "description", "Human-readable title or filename for the document."),
                        "text", Map.of(
                                "type", "string",
                                "description", "Raw text content of the document to chunk and embed.")
                ))
                .required(List.of("id", "title", "text"))
                .build();

        var toolDef = McpSchema.Tool.builder()
                .name("ingest_document")
                .description("Add a new document to VectorFlow's knowledge base. "
                + "Publishes a Kafka UPSERT event that the ingestion service processes "
                + "asynchronously: it chunks the text, embeds each chunk, and stores "
                + "the vectors in Qdrant. Use get_ingestion_status to check completion.")
                .inputSchema(schema)
                .build();

        return new McpServerFeatures.SyncToolSpecification(toolDef, this::handle);
    }

    private McpSchema.CallToolResult handle(McpSyncServerExchange exchange,
                                            McpSchema.CallToolRequest request) {
        Map<String, Object> args = request.arguments() != null ? request.arguments() : Map.of();
        String id    = (String) args.get("id");
        String title = (String) args.get("title");
        String text  = (String) args.get("text");

        log.info("[IngestTool] id='{}' title='{}'", id, title);

        try {
            DocumentIngestEvent event = DocumentIngestEvent.of(
                    id,
                    title,
                    text,
                    "text/plain",
                    DocumentIngestEvent.EventType.UPSERT,
                    embeddingModel,
                    Map.of()
            );
            kafkaGateway.publish(event);

            return McpSchema.CallToolResult.builder()
                    .addTextContent(
                            "Ingest event published for document '" + id + "' (title: \"" + title + "\"). "
                            + "The ingestion service will chunk, embed, and index the document asynchronously. "
                            + "Use get_ingestion_status(\"" + id + "\") to verify completion.")
                    .isError(false)
                    .build();

        } catch (Exception ex) {
            log.error("[IngestTool] Failed to publish ingest event for id='{}'", id, ex);
            return McpSchema.CallToolResult.builder()
                    .addTextContent("Error publishing ingest event: " + ex.getMessage())
                    .isError(true)
                    .build();
        }
    }
}
