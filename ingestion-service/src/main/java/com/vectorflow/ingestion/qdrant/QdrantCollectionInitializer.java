package com.vectorflow.ingestion.qdrant;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Ensures the Qdrant collection exists as soon as the application context
 * is fully started — before any Kafka messages are consumed.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class QdrantCollectionInitializer {

    private final QdrantVectorService qdrantVectorService;

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        try {
            log.info("Verifying Qdrant collection on startup …");
            qdrantVectorService.ensureCollection();
            log.info("Qdrant collection ready.");
        } catch (Exception ex) {
            // Log and continue — the consumer will fail fast on first upsert
            // rather than preventing startup entirely.
            log.error("Failed to initialise Qdrant collection: {}", ex.getMessage(), ex);
        }
    }
}
