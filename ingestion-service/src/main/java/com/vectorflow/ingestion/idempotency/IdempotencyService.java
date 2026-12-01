package com.vectorflow.ingestion.idempotency;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Redis-backed idempotency guard.
 *
 * <p>Before processing any {@code DocumentIngestEvent} the consumer calls
 * {@link #isAlreadyProcessed(String)} with the event's {@code idempotencyKey}.
 * If Redis already holds the key the event is skipped (committed but not processed).
 * On successful Qdrant upsert the consumer calls {@link #markProcessed(String)}
 * to record the key with a configurable TTL.
 *
 * <p>This provides exactly-once <em>semantics</em> on top of Kafka's
 * at-least-once delivery guarantee, without requiring Kafka transactions.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private static final String KEY_PREFIX = "vf:idempotency:";
    private static final String SENTINEL   = "1";

    private final RedisTemplate<String, String> redisTemplate;

    @Value("${vectorflow.idempotency.ttl-hours:24}")
    private long ttlHours;

    /**
     * Returns {@code true} if this {@code key} was already processed successfully.
     */
    public boolean isAlreadyProcessed(String key) {
        Boolean exists = redisTemplate.hasKey(KEY_PREFIX + key);
        if (Boolean.TRUE.equals(exists)) {
            log.debug("Idempotency hit — skipping key={}", key);
            return true;
        }
        return false;
    }

    /**
     * Records {@code key} as processed.  The key expires after {@code ttlHours}
     * so storage does not grow unboundedly.
     */
    public void markProcessed(String key) {
        redisTemplate.opsForValue()
                .set(KEY_PREFIX + key, SENTINEL, Duration.ofHours(ttlHours));
        log.debug("Idempotency key recorded key={} ttlHours={}", key, ttlHours);
    }

    /**
     * Removes a key — called when a document is deleted from Qdrant so the
     * same documentId can be re-ingested cleanly in the future.
     */
    public void clear(String key) {
        redisTemplate.delete(KEY_PREFIX + key);
    }
}
