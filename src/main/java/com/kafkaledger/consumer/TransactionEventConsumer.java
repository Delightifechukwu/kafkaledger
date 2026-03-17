package com.kafkaledger.consumer;

import com.kafkaledger.idempotency.IdempotencyService;
import com.kafkaledger.model.TransactionEvent;
import com.kafkaledger.service.LedgerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for transaction events.
 *
 * Flow:
 *   1. Receive message from ledger.transaction.events
 *   2. Check idempotency key in Redis → skip if already processed
 *   3. Post double-entry ledger entries via LedgerService
 *   4. Mark idempotency key as processed in Redis
 *   5. Manually ACK the Kafka offset
 *
 * On failure:
 *   - Spring Kafka retries via retry topics (non-blocking)
 *   - After maxRetries exhausted → routed to DLT
 *   - DLT handler logs and stores for manual replay
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TransactionEventConsumer {

    private final LedgerService ledgerService;
    private final IdempotencyService idempotencyService;

    @RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
        autoCreateTopics = "false",
        dltTopicSuffix = ".DLT"
    )
    @KafkaListener(
        topics = "${kafkaledger.topics.transaction-events}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            ConsumerRecord<String, TransactionEvent> record,
            Acknowledgment acknowledgment,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        TransactionEvent event = record.value();

        log.info("Received transaction event: key={}, topic={}, partition={}, offset={}",
            event.getIdempotencyKey(), topic, partition, offset);

        // Step 1: Idempotency check — prevents duplicate processing
        if (!idempotencyService.tryAcquire(event.getIdempotencyKey())) {
            log.warn("Skipping duplicate event: idempotencyKey={}", event.getIdempotencyKey());
            acknowledgment.acknowledge();
            return;
        }

        try {
            // Step 2: Post the double-entry transaction
            var entries = ledgerService.postTransaction(event);

            // Step 3: Mark as processed in Redis with transaction ref
            idempotencyService.markProcessed(
                event.getIdempotencyKey(),
                event.getTransactionRef()
            );

            log.info("Successfully processed transaction: ref={}, entries={}",
                event.getTransactionRef(), entries.size());

            // Step 4: Manually ACK — only after successful DB commit
            acknowledgment.acknowledge();

        } catch (Exception ex) {
            // Release idempotency key so retry can reacquire
            idempotencyService.release(event.getIdempotencyKey());
            log.error("Failed to process transaction event: ref={}, error={}",
                event.getTransactionRef(), ex.getMessage(), ex);
            // Re-throw to trigger Spring Kafka retry mechanism
            throw ex;
        }
    }

    /**
     * DLT handler — invoked after all retries are exhausted.
     * Records the failed event for alerting and manual replay.
     */
    @DltHandler
    public void handleDlt(
            ConsumerRecord<String, TransactionEvent> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.EXCEPTION_MESSAGE) String errorMessage) {

        TransactionEvent event = record.value();

        log.error("DLT: Transaction event permanently failed. " +
                "idempotencyKey={}, transactionRef={}, topic={}, error={}",
            event.getIdempotencyKey(),
            event.getTransactionRef(),
            topic,
            errorMessage);

        // TODO: Persist to dead_letter_events table for ops dashboard + manual replay
        // TODO: Trigger PagerDuty / alerting
    }
}
