package com.vectorflow.mcp.tools;

import io.qdrant.client.QdrantClient;
import io.qdrant.client.grpc.Points;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * MCP Tool: {@code get_ingestion_status}
 *
 * <p>Directly queries Qdrant to count how many vector chunks are stored for a
 * given {@code documentId}. This is the simplest and most reliable way to
 * verify ingestion/deletion without adding any extra infrastructure.
 *
 * <h3>Return values</h3>
 * <ul>
 *   <li>0 chunks → not yet ingested or already deleted.</li>
 *   <li>N chunks → document is indexed and searchable.</li>
 * </ul>
 *
 * <h3>MCP Tool JSON Schema</h3>
 * <pre>
 * {
 *   "documentId": "string — the document ID to check"
 * }
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IngestionStatusTool {

    private final QdrantClient qdrantClient;

    @Qualifier("qdrantCollectionName")
    private final String qdrantCollectionName;

    public McpServerFeatures.SyncToolSpecification toolSpecification() {

        var schema = McpSchema.JsonSchema.builder()
                .type("object")
                .properties(Map.of(
                        "documentId", Map.of(
                                "type", "string",
                                "description", "The unique document ID to check in Qdrant.")
                ))
                .required(List.of("documentId"))
                .build();

        var toolDef = McpSchema.Tool.builder()
                .name("get_ingestion_status")
                .description("Check whether a document has been indexed in VectorFlow. "
                + "Queries Qdrant directly and returns the number of vector chunks stored "
                + "for the given documentId. 0 means not indexed (or deleted). "
                + "Call this after ingest_document or delete_document to verify completion.")
                .inputSchema(schema)
                .build();

        return new McpServerFeatures.SyncToolSpecification(toolDef, this::handle);
    }

    private McpSchema.CallToolResult handle(McpSyncServerExchange exchange,
                                            McpSchema.CallToolRequest request) {
        Map<String, Object> args = request.arguments() != null ? request.arguments() : Map.of();
        String documentId = (String) args.get("documentId");

        log.info("[IngestionStatusTool] documentId='{}'", documentId);

        try {
            // Use Qdrant's scroll API to count all points matching the documentId payload filter.
            Points.ScrollResponse response = qdrantClient.scrollAsync(
                    Points.ScrollPoints.newBuilder()
                            .setCollectionName(qdrantCollectionName)
                            .setFilter(Points.Filter.newBuilder()
                                    .addMust(Points.Condition.newBuilder()
                                            .setField(Points.FieldCondition.newBuilder()
                                                    .setKey("documentId")
                                                    .setMatch(Points.Match.newBuilder()
                                                            .setKeyword(documentId)
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .setLimit(1000) // realistic upper bound for a single document
                            .setWithPayload(Points.WithPayloadSelector.newBuilder()
                                    .setEnable(false) // only need count, not payloads
                                    .build())
                            .build()
            ).get();

            int chunkCount = response.getResultCount();

            String status;
            if (chunkCount == 0) {
                status = "Document '" + documentId + "' has NOT been indexed yet "
                        + "(0 chunks found in Qdrant). "
                        + "If you just called ingest_document, please wait a few seconds "
                        + "and try again.";
            } else {
                status = "Document '" + documentId + "' is INDEXED with "
                        + chunkCount + " chunk(s) in Qdrant collection '"
                        + qdrantCollectionName + "'.";
            }

            log.info("[IngestionStatusTool] documentId='{}' chunkCount={}", documentId, chunkCount);

            return McpSchema.CallToolResult.builder()
                    .addTextContent(status)
                    .isError(false)
                    .build();

        } catch (ExecutionException | InterruptedException ex) {
            log.error("[IngestionStatusTool] Qdrant query failed for documentId='{}'", documentId, ex);
            return McpSchema.CallToolResult.builder()
                    .addTextContent("Error querying Qdrant: " + ex.getMessage())
                    .isError(true)
                    .build();
        }
    }
}
