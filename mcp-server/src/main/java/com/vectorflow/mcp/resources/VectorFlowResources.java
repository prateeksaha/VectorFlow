package com.vectorflow.mcp.resources;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.grpc.Collections.CollectionInfo;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.List;
import java.util.Map;

/**
 * MCP Resources exposed by VectorFlow.
 *
 * <p>Resources are <em>read-only data</em> that the MCP client can request at
 * any time — they do not cause side-effects. They complement Tools (which perform
 * actions) and Prompts (which are templates).
 *
 * <h2>Exposed Resources</h2>
 * <ol>
 *   <li>{@code vectorflow://collection/stats} — Qdrant collection statistics
 *       (point count, vector count, segment count, status).</li>
 *   <li>{@code vectorflow://config/embedding-model} — the currently configured
 *       embedding model name and Ollama base URL.</li>
 *   <li>{@code vectorflow://documents/{id}} — retrieves the stored chunks for
 *       a specific document directly from Qdrant (read-only view).</li>
 * </ol>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class VectorFlowResources {

    private final QdrantClient qdrantClient;
    private final ObjectMapper objectMapper;
    private final WebClient.Builder webClientBuilder;

    @Qualifier("qdrantCollectionName")
    private final String qdrantCollectionName;

    @Value("${spring.ai.ollama.embedding.model:nomic-embed-text}")
    private String embeddingModel;

    @Value("${spring.ai.ollama.base-url:http://localhost:11434}")
    private String ollamaBaseUrl;

    @Value("${vectorflow.retrieval.base-url:http://localhost:8081}")
    private String retrievalBaseUrl;

    /**
     * Returns all resource specifications to be registered with the MCP server.
     */
    public List<McpServerFeatures.SyncResourceSpecification> resourceSpecifications() {
        return List.of(
                collectionStatsResource(),
                embeddingModelConfigResource(),
                documentChunksResourceTemplate()
        );
    }

    // ── 1. Collection stats ───────────────────────────────────────────────

    private McpServerFeatures.SyncResourceSpecification collectionStatsResource() {
        var resource = McpSchema.Resource.builder()
                .uri("vectorflow://collection/stats")
                .name("Qdrant Collection Statistics")
                .description("Real-time stats for the VectorFlow Qdrant collection: "
                + "total points, vectors, segments, and collection status.")
                .mimeType("application/json")
                .build();
        return new McpServerFeatures.SyncResourceSpecification(resource, this::readCollectionStats);
    }

    private McpSchema.ReadResourceResult readCollectionStats(McpSyncServerExchange exchange,
                                                              McpSchema.ReadResourceRequest req) {
        try {
            CollectionInfo info = qdrantClient
                    .getCollectionInfoAsync(qdrantCollectionName)
                    .get();

            Map<String, Object> stats = Map.of(
                    "collectionName",  qdrantCollectionName,
                    "status",          info.getStatus().name(),
                    "vectorsCount",    info.getVectorsCount(),
                    "indexedVectorsCount", info.getIndexedVectorsCount(),
                    "pointsCount",     info.getPointsCount(),
                    "segmentsCount",   info.getSegmentsCount()
            );

            String json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(stats);
            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(req.uri(), "application/json", json)));

        } catch (Exception ex) {
            log.error("[VectorFlowResources] Failed to fetch collection stats", ex);
            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(req.uri(), "text/plain",
                            "Error fetching stats: " + ex.getMessage())));
        }
    }

    // ── 2. Embedding model config ─────────────────────────────────────────

    private McpServerFeatures.SyncResourceSpecification embeddingModelConfigResource() {
        var resource = McpSchema.Resource.builder()
                .uri("vectorflow://config/embedding-model")
                .name("Embedding Model Configuration")
                .description("Currently active embedding model name and Ollama base URL used by VectorFlow.")
                .mimeType("application/json")
                .build();
        return new McpServerFeatures.SyncResourceSpecification(resource, this::readEmbeddingModelConfig);
    }

    private McpSchema.ReadResourceResult readEmbeddingModelConfig(McpSyncServerExchange exchange,
                                                                   McpSchema.ReadResourceRequest req) {
        try {
            Map<String, String> config = Map.of(
                    "embeddingModel", embeddingModel,
                    "ollamaBaseUrl",  ollamaBaseUrl,
                    "note",           "Changing the model requires re-embedding all documents (RE_EMBED event)."
            );
            String json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(config);
            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(req.uri(), "application/json", json)));
        } catch (Exception ex) {
            log.error("[VectorFlowResources] Failed to serialize embedding config", ex);
            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(req.uri(), "text/plain",
                            "Error: " + ex.getMessage())));
        }
    }

    // ── 3. Document chunks (URI template) ────────────────────────────────

    private McpServerFeatures.SyncResourceSpecification documentChunksResourceTemplate() {
        // Resource templates use {id} placeholders in the URI.
        // The MCP client fills in the actual document ID.
        var resource = McpSchema.Resource.builder()
                .uri("vectorflow://documents/{id}")
                .name("Document Chunks")
                .description("Read the stored vector chunks for a specific document. "
                + "Replace {id} with the actual document ID, e.g. vectorflow://documents/doc-123")
                .mimeType("application/json")
                .build();
        return new McpServerFeatures.SyncResourceSpecification(resource, this::readDocumentChunks);
    }

    private McpSchema.ReadResourceResult readDocumentChunks(McpSyncServerExchange exchange,
                                                             McpSchema.ReadResourceRequest req) {
        // Extract the document ID from the URI: vectorflow://documents/{id}
        String uri = req.uri();
        String documentId = uri.replace("vectorflow://documents/", "").trim();

        if (documentId.isEmpty() || documentId.equals("{id}")) {
            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(uri, "text/plain",
                            "Invalid URI: replace {id} with an actual document ID.")));
        }

        log.info("[VectorFlowResources] Reading chunks for documentId='{}'", documentId);

        try {
            // Scroll all chunks for this document from Qdrant
            var response = qdrantClient.scrollAsync(
                    io.qdrant.client.grpc.Points.ScrollPoints.newBuilder()
                            .setCollectionName(qdrantCollectionName)
                            .setFilter(io.qdrant.client.grpc.Points.Filter.newBuilder()
                                    .addMust(io.qdrant.client.grpc.Points.Condition.newBuilder()
                                            .setField(io.qdrant.client.grpc.Points.FieldCondition.newBuilder()
                                                    .setKey("documentId")
                                                    .setMatch(io.qdrant.client.grpc.Points.Match.newBuilder()
                                                            .setKeyword(documentId)
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .setLimit(200)
                            .setWithPayload(io.qdrant.client.grpc.Points.WithPayloadSelector.newBuilder()
                                    .setEnable(true)
                                    .build())
                            .build()
            ).get();

            if (response.getResultCount() == 0) {
                String msg = "No chunks found for documentId='" + documentId
                        + "'. The document may not be indexed yet or does not exist.";
                return new McpSchema.ReadResourceResult(List.of(
                        new McpSchema.TextResourceContents(uri, "text/plain", msg)));
            }

            // Convert to a simple list of chunk maps
            List<Map<String, Object>> chunks = response.getResultList().stream()
                    .map(point -> {
                        Map<String, Object> m = new java.util.LinkedHashMap<>();
                        m.put("pointId", point.getId().getUuid());
                        point.getPayloadMap().forEach((k, v) -> m.put(k, switch (v.getKindCase()) {
                            case STRING_VALUE  -> v.getStringValue();
                            case INTEGER_VALUE -> v.getIntegerValue();
                            case DOUBLE_VALUE  -> v.getDoubleValue();
                            case BOOL_VALUE    -> v.getBoolValue();
                            default            -> String.valueOf(v);
                        }));
                        return m;
                    })
                    .toList();

            String json = objectMapper.writerWithDefaultPrettyPrinter()
                    .writeValueAsString(Map.of(
                            "documentId", documentId,
                            "chunkCount", chunks.size(),
                            "chunks",     chunks
                    ));

            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(uri, "application/json", json)));

        } catch (Exception ex) {
            log.error("[VectorFlowResources] Failed to read chunks for documentId='{}'", documentId, ex);
            return new McpSchema.ReadResourceResult(List.of(
                    new McpSchema.TextResourceContents(uri, "text/plain",
                            "Error reading chunks: " + ex.getMessage())));
        }
    }
}
