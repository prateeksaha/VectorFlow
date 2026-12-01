package com.vectorflow.ingestion.consumer;

/**
 * Wraps any exception thrown during the ingestion pipeline so that
 * {@link org.springframework.kafka.listener.DefaultErrorHandler} can
 * classify it uniformly for retry and DLQ routing.
 */
public class IngestionProcessingException extends RuntimeException {

    public IngestionProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
