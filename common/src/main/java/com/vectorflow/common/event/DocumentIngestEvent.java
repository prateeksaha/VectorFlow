package com.vectorflow.common.event;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Kafka event that represents a document or change event arriving on the
 * {@code document-ingest} topic.  Producers publish this whenever a document
 * is created, updated, or deleted.
 *
 * <p>The {@code eventType} field drives idempotency logic inside the consumer:
 * <ul>
 *   <li>{@code UPSERT} – chunk, embed and upsert into Qdrant.</li>
 *   <li>{@code DELETE} – remove all Qdrant points whose payload contains this
 *       {@code documentId}.</li>
 *   <li>{@code RE_EMBED} – force re-embedding of an already-indexed document
 *       (emitted by the model-change Kafka Streams topology).</li>
 * </ul>
 */
public record DocumentIngestEvent(

        /** Stable, globally unique document identifier used as idempotency key. */
        @NotBlank
        String documentId,

        /** Human-readable title or filename. */
        @NotBlank
        String title,

        /** Raw document content. May be null for DELETE events. */
        String content,

        /** MIME type, e.g. {@code text/plain}, {@code application/pdf}. */
        String contentType,

        /** Event semantics. */
        @NotNull
        EventType eventType,

        /**
         * Embedding model identifier used to produce this event.
         * Re-indexing is triggered when the active model differs from this.
         */
        String embeddingModel,

        /** Arbitrary key-value metadata stored alongside the vector. */
        Map<String, String> metadata,

        /** Wall-clock time the event was created by the producer. */
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        Instant occurredAt,

        /**
         * Deduplication token set by producers.
         * Consumers skip processing if this token was already seen.
         */
        String idempotencyKey

) {

    /** Canonical factory – auto-assigns idempotency key when not provided. */
    public static DocumentIngestEvent of(
            String documentId,
            String title,
            String content,
            String contentType,
            EventType eventType,
            String embeddingModel,
            Map<String, String> metadata) {

        return new DocumentIngestEvent(
                documentId,
                title,
                content,
                contentType,
                eventType,
                embeddingModel,
                metadata,
                Instant.now(),
                UUID.randomUUID().toString()
        );
    }

    public enum EventType {
        UPSERT,
        DELETE,
        RE_EMBED
    }
}
