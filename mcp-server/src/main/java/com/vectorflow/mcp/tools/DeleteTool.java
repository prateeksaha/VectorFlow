package com.vectorflow.mcp.tools;

import com.vectorflow.common.event.DocumentIngestEvent;
import com.vectorflow.mcp.service.McpKafkaGateway;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * MCP Tool: {@code delete_document}
 *
 * <p>Publishes a Kafka {@code DELETE} event to the {@code document-ingest} topic.
 * The ingestion-service consumer removes all Qdrant points whose payload field
 * {@code documentId} matches the given ID.
 *
 * <p>Like ingest, this operation is asynchronous — it returns after the event
 * is published. Use {@code get_ingestion_status} to confirm the document has
 * been fully removed (the status call will show 0 chunks).
 *
 * <h3>MCP Tool JSON Schema</h3>
 * <pre>
 * {
 *   "id": "string — the document ID to delete"
 * }
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeleteTool {

    private final McpKafkaGateway kafkaGateway;

    public McpServerFeatures.SyncToolSpecification toolSpecification() {

        var schema = McpSchema.JsonSchema.builder()
                .type("object")
                .properties(Map.of(
                        "id", Map.of(
                                "type", "string",
                                "description", "The unique document ID whose vectors should be removed from Qdrant.")
                ))
                .required(List.of("id"))
                .build();

        var toolDef = McpSchema.Tool.builder()
                .name("delete_document")
                .description("Remove a document from VectorFlow's knowledge base. "
                + "Publishes a Kafka DELETE event that the ingestion service processes "
                + "asynchronously by deleting all Qdrant vectors for this document ID. "
                + "Use get_ingestion_status after deletion to confirm 0 chunks remain.")
                .inputSchema(schema)
                .build();

        return new McpServerFeatures.SyncToolSpecification(toolDef, this::handle);
    }

    private McpSchema.CallToolResult handle(McpSyncServerExchange exchange,
                                            McpSchema.CallToolRequest request) {
        Map<String, Object> args = request.arguments() != null ? request.arguments() : Map.of();
        String id = (String) args.get("id");

        log.info("[DeleteTool] id='{}'", id);

        try {
            DocumentIngestEvent event = DocumentIngestEvent.of(
                    id,
                    "",                         // title not needed for DELETE
                    null,                        // content null for DELETE
                    "text/plain",
                    DocumentIngestEvent.EventType.DELETE,
                    null,
                    Map.of()
            );
            kafkaGateway.publish(event);

            return McpSchema.CallToolResult.builder()
                    .addTextContent(
                            "Delete event published for document '" + id + "'. "
                            + "The ingestion service will remove all associated vectors from Qdrant asynchronously. "
                            + "Use get_ingestion_status(\"" + id + "\") to confirm removal (expect 0 chunks).")
                    .isError(false)
                    .build();

        } catch (Exception ex) {
            log.error("[DeleteTool] Failed to publish delete event for id='{}'", id, ex);
            return McpSchema.CallToolResult.builder()
                    .addTextContent("Error publishing delete event: " + ex.getMessage())
                    .isError(true)
                    .build();
        }
    }
}
