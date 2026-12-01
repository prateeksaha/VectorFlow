package com.vectorflow.ingestion.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.vectorflow.common.event.DocumentIngestEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

/**
 * Kafka Streams topology for <strong>incremental re-indexing</strong>.
 *
 * <p>When the active embedding model changes (e.g. upgrading from
 * {@code text-embedding-ada-002} to {@code text-embedding-3-small}),
 * an operator publishes a model-change event to the
 * {@code vectorflow.model-change} topic containing the new model identifier.
 *
 * <p>This topology:
 * <ol>
 *   <li>Reads all previously-indexed events from the {@code document-ingest}
 *       topic (replayed from offset 0 via a separate consumer group).</li>
 *   <li>Filters out events whose {@code embeddingModel} matches the new model
 *       (already up-to-date).</li>
 *   <li>Transforms each stale event into a {@code RE_EMBED} event and writes
 *       it to the {@code vectorflow.re-embed} topic.</li>
 *   <li>The normal {@link com.vectorflow.ingestion.consumer.DocumentIngestionConsumer}
 *       picks up {@code RE_EMBED} events and re-embeds with the current model.</li>
 * </ol>
 *
 * <p>This design means re-indexing is incremental and observable — each
 * RE_EMBED event is a first-class Kafka message with its own offset, lag,
 * and retry semantics.
 */
@Slf4j
@Configuration
public class ReIndexingTopology {

    @Value("${vectorflow.kafka.topics.document-ingest}")
    private String documentIngestTopic;

    @Value("${vectorflow.kafka.topics.re-embed}")
    private String reEmbedTopic;

    @Value("${spring.ai.openai.embedding.options.model:text-embedding-3-small}")
    private String activeModel;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    /**
     * Declares the KStream topology as a Spring bean.
     * Spring Kafka auto-detects {@link StreamsBuilder} beans annotated with
     * {@code @Bean} and starts the Streams application automatically.
     */
    @Bean
    public KStream<String, DocumentIngestEvent> reIndexingStream(StreamsBuilder builder) {

        JsonSerde<DocumentIngestEvent> eventSerde = new JsonSerde<>(
                DocumentIngestEvent.class, MAPPER
        );

        KStream<String, DocumentIngestEvent> source = builder.stream(
                documentIngestTopic,
                Consumed.with(Serdes.String(), eventSerde)
        );

        source
                // Only process UPSERT events (original indexings)
                .filter((key, event) ->
                        event != null
                        && event.eventType() == DocumentIngestEvent.EventType.UPSERT
                )
                // Skip events already embedded with the active model
                .filter((key, event) ->
                        !activeModel.equals(event.embeddingModel())
                )
                // Convert to RE_EMBED event
                .mapValues(event -> {
                    log.info("Scheduling re-embed documentId={} oldModel={} newModel={}",
                            event.documentId(), event.embeddingModel(), activeModel);
                    return DocumentIngestEvent.of(
                            event.documentId(),
                            event.title(),
                            event.content(),
                            event.contentType(),
                            DocumentIngestEvent.EventType.RE_EMBED,
                            activeModel,
                            event.metadata()
                    );
                })
                // Write to the re-embed topic (consumed by the normal ingestion consumer)
                .to(reEmbedTopic);

        log.info("Re-indexing Kafka Streams topology registered. "
                + "Watching '{}' → '{}' for model drift (active={})",
                documentIngestTopic, reEmbedTopic, activeModel);

        return source;
    }
}
