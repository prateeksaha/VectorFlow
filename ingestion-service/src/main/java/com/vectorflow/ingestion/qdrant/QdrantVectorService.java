package com.vectorflow.ingestion.qdrant;

import com.vectorflow.common.model.ChunkEmbeddingResult;
import com.vectorflow.ingestion.metrics.IngestionMetrics;
import io.micrometer.core.instrument.Timer;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.grpc.Collections;
import io.qdrant.client.grpc.Points.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static io.qdrant.client.PointIdFactory.id;
import static io.qdrant.client.ValueFactory.value;
import static io.qdrant.client.VectorsFactory.vectors;

/**
 * Thin wrapper around the Qdrant gRPC client for the ingestion service.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Ensure the target collection exists (creates it on first run).</li>
 *   <li>Batch-upsert {@link ChunkEmbeddingResult} as Qdrant {@code PointStruct}s.</li>
 *   <li>Delete all points matching a {@code documentId} filter (for DELETE events).</li>
 * </ul>
 *
 * <p>All gRPC calls are synchronous inside virtual threads — no reactive overhead,
 * and the virtual thread parks cheaply while waiting for the gRPC response.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class QdrantVectorService {

    private final QdrantClient    client;
    private final String          qdrantCollectionName;
    private final IngestionMetrics metrics;

    @Value("${vectorflow.qdrant.vector-size:1536}")
    private int vectorSize;

    /**
     * Ensures the Qdrant collection exists; creates it with cosine distance if not.
     * Called once at startup via {@link QdrantCollectionInitializer}.
     */
    public void ensureCollection() throws ExecutionException, InterruptedException {
        boolean exists = client.listCollectionsAsync()
                .get()
                .stream()
                .anyMatch(c -> c.equals(qdrantCollectionName));

        if (!exists) {
            log.info("Creating Qdrant collection '{}'", qdrantCollectionName);
            // Qdrant client 1.9.1: createCollectionAsync(name, VectorParams)
            client.createCollectionAsync(
                    qdrantCollectionName,
                    Collections.VectorParams.newBuilder()
                            .setSize(vectorSize)
                            .setDistance(Collections.Distance.Cosine)
                            .build()
            ).get();
            log.info("Collection '{}' created (size={}, distance=Cosine)",
                    qdrantCollectionName, vectorSize);
        }
    }

    /**
     * Upserts a batch of {@link ChunkEmbeddingResult}s into Qdrant.
     *
     * <p>Using upsert (not insert) makes this operation idempotent at the
     * Qdrant level — re-embedding the same chunk overwrites the existing point.
     */
    public void upsert(List<ChunkEmbeddingResult> chunks) throws ExecutionException, InterruptedException {
        if (chunks.isEmpty()) return;

        List<PointStruct> points = chunks.stream()
                .map(this::toPointStruct)
                .toList();

        Timer.Sample sample = metrics.startQdrantUpsertTimer();
        try {
            client.upsertAsync(qdrantCollectionName, points).get();
            metrics.stopQdrantUpsertTimer(sample, "success");
            log.debug("Upserted {} point(s) into collection '{}'", points.size(), qdrantCollectionName);
        } catch (Exception ex) {
            metrics.stopQdrantUpsertTimer(sample, "error");
            throw ex;
        }
    }

    /**
     * Deletes all points whose payload field {@code documentId} matches the given value.
     * Used for DELETE events to fully remove a document from the vector store.
     */
    public void deleteByDocumentId(String documentId) throws ExecutionException, InterruptedException {
        log.info("Deleting all Qdrant points for documentId={}", documentId);
        client.deleteAsync(
                qdrantCollectionName,
                Filter.newBuilder()
                        .addMust(Condition.newBuilder()
                                .setField(FieldCondition.newBuilder()
                                        .setKey("documentId")
                                        .setMatch(Match.newBuilder()
                                                .setKeyword(documentId)
                                                .build())
                                        .build())
                                .build())
                        .build()
        ).get();
    }

    /* ── private helpers ────────────────────────────────────────────────── */

    private PointStruct toPointStruct(ChunkEmbeddingResult chunk) {
        List<Float> floatVector = chunk.vector().stream()
                .map(Double::floatValue)
                .toList();

        PointStruct.Builder builder = PointStruct.newBuilder()
                .setId(id(UUID.fromString(chunk.pointId())))
                .setVectors(vectors(floatVector))
                .putPayload("documentId",  value(chunk.documentId()))
                .putPayload("chunkIndex",  value(chunk.chunkIndex()))
                .putPayload("chunkText",   value(chunk.chunkText()))
                .putPayload("modelId",     value(chunk.modelId()));

        // Store all metadata fields as payload so retrieval can filter by them
        if (chunk.metadata() != null) {
            chunk.metadata().forEach((k, v) -> {
                if (v != null) builder.putPayload(k, value(v));
            });
        }

        return builder.build();
    }
}
