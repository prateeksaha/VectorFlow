package com.vectorflow.retrieval.service;

import com.vectorflow.common.model.SearchRequest;
import com.vectorflow.common.model.SearchResult;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.grpc.Points.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;



/**
 * Core retrieval service: embed query → Qdrant ANN search → ranked results.
 *
 * <p>Search flow:
 * <ol>
 *   <li>Embed the natural-language {@code query} using the same
 *       {@link EmbeddingModel} used during ingestion (Spring AI abstraction).</li>
 *   <li>Execute a Qdrant nearest-neighbour search with cosine similarity,
 *       applying the caller's {@code topK} and {@code scoreThreshold}.</li>
 *   <li>Map Qdrant {@link ScoredPoint}s back to {@link SearchResult} records.</li>
 * </ol>
 *
 * <p>Query embedding latency is recorded in the
 * {@code vectorflow_retrieval_query_latency_ms} Micrometer histogram.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RetrievalService {

    private final EmbeddingModel embeddingModel;
    private final QdrantClient   qdrantClient;
    private final String         qdrantCollectionName;
    private final MeterRegistry  meterRegistry;

    /**
     * Performs semantic search against Qdrant.
     *
     * @param request validated search parameters.
     * @return ranked list of matching chunks, filtered by {@code scoreThreshold}.
     */
    public List<SearchResult> search(SearchRequest request)
            throws ExecutionException, InterruptedException {

        // ── 1. Embed the query ─────────────────────────────────────────────
        // Spring AI 1.0.0-M1: EmbeddingModel.embed(String) returns List<Double>
        Timer.Sample embSample = Timer.start(meterRegistry);
        List<Double> embedding = embeddingModel.embed(request.query());
        embSample.stop(Timer.builder("vectorflow_retrieval_query_latency_ms")
                .description("Query embedding latency")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry));

        List<Float> queryVector = new ArrayList<>(embedding.size());
        for (Double v : embedding) queryVector.add(v.floatValue());

        // ── 2. Qdrant ANN search ───────────────────────────────────────────
        Timer.Sample searchSample = Timer.start(meterRegistry);
        List<ScoredPoint> hits;
        try {
            hits = qdrantClient.searchAsync(
                    SearchPoints.newBuilder()
                            .setCollectionName(qdrantCollectionName)
                            .addAllVector(queryVector)
                            .setLimit(request.topK())
                            .setScoreThreshold((float) request.scoreThreshold())
                            .setWithPayload(WithPayloadSelector.newBuilder().setEnable(true).build())
                            .build()
            ).get();
        } finally {
            searchSample.stop(Timer.builder("vectorflow_retrieval_qdrant_search_latency_ms")
                    .description("Qdrant ANN search latency")
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .register(meterRegistry));
        }

        log.debug("query='{}' topK={} threshold={} hits={}",
                request.query(), request.topK(), request.scoreThreshold(), hits.size());

        // ── 3. Map results ─────────────────────────────────────────────────
        return hits.stream()
                .map(this::toSearchResult)
                .toList();
    }

    private SearchResult toSearchResult(ScoredPoint point) {
        Map<String, Object> payload = new HashMap<>();
        point.getPayloadMap().forEach((k, v) ->
                payload.put(k, extractValue(v))
        );

        String documentId = String.valueOf(payload.getOrDefault("documentId", ""));
        int chunkIndex    = Integer.parseInt(
                String.valueOf(payload.getOrDefault("chunkIndex", "0")));
        String chunkText  = String.valueOf(payload.getOrDefault("chunkText", ""));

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
