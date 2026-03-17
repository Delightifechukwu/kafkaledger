package com.kafkaledger.idempotency;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Idempotency guard using Redis.
 *
 * Pattern:
 *   1. Before processing: check if idempotencyKey exists in Redis
 *   2. If exists → skip (already processed), return cached result
 *   3. If not exists → process, then write key to Redis with TTL
 *
 * This ensures that duplicate Kafka messages (e.g. producer retries,
 * consumer rebalances) do NOT cause duplicate ledger entries.
 *
 * Redis key format: "idempotency:ledger:{idempotencyKey}"
 * Redis value: "PROCESSED" or the transaction reference
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {

    private static final String KEY_PREFIX = "idempotency:ledger:";
    private static final String PROCESSING_SENTINEL = "PROCESSING";

    private final StringRedisTemplate redisTemplate;

    @Value("${kafkaledger.idempotency.ttl-seconds}")
    private long ttlSeconds;

    /**
     * Attempts to claim the idempotency key.
     * Returns true if this is the FIRST time we're processing this key.
     * Returns false if already processed (duplicate — should be skipped).
     *
     * Uses SET NX (set if not exists) for atomic check-and-set.
     */
    public boolean tryAcquire(String idempotencyKey) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        Boolean acquired = redisTemplate.opsForValue()
            .setIfAbsent(redisKey, PROCESSING_SENTINEL, Duration.ofSeconds(ttlSeconds));

        if (Boolean.TRUE.equals(acquired)) {
            log.debug("Idempotency key acquired: {}", idempotencyKey);
            return true;
        }

        log.warn("Duplicate event detected, skipping processing for key: {}", idempotencyKey);
        return false;
    }

    /**
     * Marks the idempotency key as successfully processed
     * with the resulting transaction reference.
     */
    public void markProcessed(String idempotencyKey, String transactionRef) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        redisTemplate.opsForValue()
            .set(redisKey, "PROCESSED:" + transactionRef, Duration.ofSeconds(ttlSeconds));
        log.debug("Marked idempotency key as processed: {} -> {}", idempotencyKey, transactionRef);
    }

    /**
     * Releases the key on failure so the message can be retried.
     * Only releases if still in PROCESSING state (not yet committed).
     */
    public void release(String idempotencyKey) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        String currentValue = redisTemplate.opsForValue().get(redisKey);
        if (PROCESSING_SENTINEL.equals(currentValue)) {
            redisTemplate.delete(redisKey);
            log.debug("Released idempotency key on failure: {}", idempotencyKey);
        }
    }

    /**
     * Returns the stored transaction ref for an already-processed key, or null.
     */
    public String getProcessedRef(String idempotencyKey) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        String value = redisTemplate.opsForValue().get(redisKey);
        if (value != null && value.startsWith("PROCESSED:")) {
            return value.substring("PROCESSED:".length());
        }
        return null;
    }
}
