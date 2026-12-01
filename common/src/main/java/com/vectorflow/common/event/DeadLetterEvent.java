package com.vectorflow.common.event;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.time.Instant;

/**
 * Envelope written to the dead-letter topic when a {@link DocumentIngestEvent}
 * exhausts all retry attempts.
 */
public record DeadLetterEvent(

        /** Original event that failed processing. */
        DocumentIngestEvent originalEvent,

        /** Class name of the terminal exception. */
        String errorType,

        /** Exception message (truncated to 2 048 chars to avoid bloating the topic). */
        String errorMessage,

        /** Full stack trace for post-mortem analysis. */
        String stackTrace,

        /** Number of processing attempts made before giving up. */
        int attemptCount,

        /** Source Kafka topic the original event came from. */
        String sourceTopic,

        /** Kafka partition the original event was consumed from. */
        int partition,

        /** Kafka offset of the original event. */
        long offset,

        /** Time the event was moved to the dead-letter topic. */
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        Instant failedAt

) {
    public static DeadLetterEvent of(
            DocumentIngestEvent original,
            Throwable cause,
            int attempts,
            String sourceTopic,
            int partition,
            long offset) {

        String stackTrace = buildStackTrace(cause);
        return new DeadLetterEvent(
                original,
                cause.getClass().getName(),
                truncate(cause.getMessage(), 2048),
                truncate(stackTrace, 8192),
                attempts,
                sourceTopic,
                partition,
                offset,
                Instant.now()
        );
    }

    private static String buildStackTrace(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (StackTraceElement e : t.getStackTrace()) {
            sb.append("\tat ").append(e).append("\n");
            if (sb.length() > 8000) break;
        }
        return sb.toString();
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "…";
    }
}
