package com.kafkaledger.producer;

import com.kafkaledger.model.TransactionEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes transaction events to Kafka.
 *
 * Partitioning strategy: key = sourceAccountId
 *   This ensures all events for the same account land on the
 *   same partition, preserving per-account ordering.
 *
 * Producer is configured with:
 *   - acks=all: waits for all in-sync replicas to confirm
 *   - enable.idempotence=true: prevents broker-side duplicates
 *   - retries=3: automatic producer-level retries
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TransactionEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafkaledger.topics.transaction-events}")
    private String transactionEventsTopic;

    /**
     * Publishes a transaction event asynchronously.
     * Uses sourceAccountId as partition key for ordering.
     */
    public CompletableFuture<SendResult<String, Object>> publishTransaction(TransactionEvent event) {
        if (event.getIdempotencyKey() == null) {
            event.setIdempotencyKey(UUID.randomUUID().toString());
        }

        log.info("Publishing transaction event: idempotencyKey={}, ref={}, amount={} {}",
            event.getIdempotencyKey(), event.getTransactionRef(),
            event.getAmount(), event.getCurrency());

        return kafkaTemplate
            .send(transactionEventsTopic, event.getSourceAccountId(), event)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Failed to publish transaction event: ref={}, error={}",
                        event.getTransactionRef(), ex.getMessage(), ex);
                } else {
                    log.info("Transaction event published: ref={}, partition={}, offset={}",
                        event.getTransactionRef(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                }
            });
    }
}
