package com.vectorflow.demo.service;

import com.vectorflow.common.model.SearchResult;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.grpc.Points.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Approach 2 — Raw Qdrant gRPC client (the "old way" you already know).
 *
 * <p>This is a copy of the core logic from your existing
 * {@code com.vectorflow.retrieval.service.RetrievalService} — deliberately
 * kept here so you can read both approaches in the same project and compare
 * them line-by-line.
 *
 * <p><strong>Every step here is explicit:</strong>
 * <ol>
 *   <li>You call {@code EmbeddingModel.embed(query)} yourself.</li>
 *   <li>You convert {@code List<Double>} → {@code List<Float>} yourself.</li>
 *   <li>You build the {@link SearchPoints} gRPC request object yourself.</li>
 *   <li>You call {@code QdrantClient.searchAsync(...).get()} yourself.</li>
 *   <li>You map {@link ScoredPoint} → {@link SearchResult} yourself.</li>
 * </ol>
 *
 * <p>All 5 steps are hidden inside {@link SpringVectorStoreService#search}
 * which is just 4 lines of code using the VectorStore abstraction.
 *
 * <p>The trade-off:
 * <ul>
 *   <li>Raw gRPC → more code, full visibility and control, Qdrant-specific</li>
 *   <li>VectorStore → less code, hidden detail, database-agnostic</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RawGrpcSearchService {

    /*
     * This is the SAME EmbeddingModel used by SpringVectorStoreService internally.
     * With the raw approach you inject it and call it yourself.
     * With VectorStore, it is injected into QdrantVectorStore and called for you.
     */
    private final EmbeddingModel embeddingModel;

    /*
     * @Qualifier needed because Spring AI VectorStore autoconfiguration also
     * creates its own QdrantClient bean. We use a separate named bean
     * (defined in RawQdrantConfig) to avoid conflicts and keep the
     * two approaches fully independent.
     */
    @Qualifier("demoRawQdrantClient")
    private final QdrantClient rawQdrantClient;

    @Qualifier("demoCollectionName")
    private final String collectionName;

    /**
     * Searches Qdrant using the raw gRPC client — same approach as
     * {@code RetrievalService} in the retrieval-service module.
     *
     * <p>Compare this method body to {@link SpringVectorStoreService#search} —
     * both return the same results but this one requires 5 explicit steps
     * versus 4 lines with VectorStore.
     *
     * @param query  natural language question
     * @param topK   number of results to return
     * @return matched chunks as {@link SearchResult} records
     */
    public List<SearchResult> search(String query, int topK)
            throws Exception {

        log.info("[RawGrpcSearch] Searching via raw QdrantClient query='{}'", query);

        // ── Step 1: Embed the query ────────────────────────────────────────
        // With VectorStore this happens inside .similaritySearch() invisibly.
        // Here you call it explicitly.
        List<Double> embedding = embeddingModel.embed(query);

        // ── Step 2: Convert Double → Float ────────────────────────────────
        // Qdrant gRPC expects float32. Spring AI EmbeddingModel returns Double.
        // VectorStore does this conversion internally.
        // With the raw client you do it yourself — this is where bugs hide
        // if you forget or get the precision wrong.
        List<Float> queryVector = new ArrayList<>(embedding.size());
        for (Double d : embedding) queryVector.add(d.floatValue());

        // ── Step 3: Build the gRPC SearchPoints request ────────────────────
        // This is the Qdrant-specific API. If you switched to pgvector you'd
        // need to rewrite this entire block.
        // VectorStore hides this behind SearchRequest.query(...).withTopK(...)
        List<ScoredPoint> hits = rawQdrantClient.searchAsync(
                SearchPoints.newBuilder()
                        .setCollectionName(collectionName)
                        .addAllVector(queryVector)          // the float vector
                        .setLimit(topK)                     // how many to return
                        .setScoreThreshold(0.0f)            // return all, let caller filter
                        .setWithPayload(WithPayloadSelector.newBuilder()
                                .setEnable(true)            // include payload fields
                                .build())
                        .build()
        ).get(); // .get() blocks — same pattern as retrieval-service

        log.info("[RawGrpcSearch] Found {} hit(s)", hits.size());

        // ── Step 4: Map ScoredPoint → SearchResult ─────────────────────────
        // VectorStore maps its response to Document internally.
        // With raw gRPC you write this mapping yourself.
        return hits.stream()
                .map(this::toSearchResult)
                .toList();
    }

    // ── private helpers ────────────────────────────────────────────────────
    // These exist because raw gRPC returns Qdrant-specific types.
    // VectorStore handles this mapping for you.

    private SearchResult toSearchResult(ScoredPoint point) {
        Map<String, Object> payload = new HashMap<>();
        point.getPayloadMap().forEach((k, v) -> payload.put(k, extractValue(v)));

        String documentId = String.valueOf(payload.getOrDefault("documentId", ""));
        int chunkIndex    = Integer.parseInt(
                String.valueOf(payload.getOrDefault("chunkIndex", "0")));
        String chunkText  = String.valueOf(payload.getOrDefault("chunkText", ""));

        // point.getScore() is the cosine similarity directly — clear and explicit.
        // With VectorStore this comes back as metadata "distance" key.
        return new SearchResult(documentId, chunkIndex, chunkText, point.getScore(), payload);
    }

    private Object extractValue(io.qdrant.client.grpc.JsonWithInt.Value v) {
        return switch (v.getKindCase()) {
            case STRING_VALUE  -> v.getStringValue();
            case INTEGER_VALUE -> v.getIntegerValue();
            case DOUBLE_VALUE  -> v.getDoubleValue();
            case BOOL_VALUE    -> v.getBoolValue();
            default            -> v.toString();
        };
    }
}
