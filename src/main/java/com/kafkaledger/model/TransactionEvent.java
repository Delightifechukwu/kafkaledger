package com.kafkaledger.model;

import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Kafka message payload for transaction events.
 * Published to ledger.transaction.events topic.
 *
 * idempotencyKey ensures exactly-once processing:
 *   - Checked in Redis before processing
 *   - Written to Redis after successful processing
 *   - TTL = 24 hours (configurable)
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TransactionEvent {

    private String idempotencyKey;      // Caller-supplied unique key (e.g. UUID)
    private String transactionRef;      // Internal transaction reference
    private String sourceAccountId;     // Account to debit
    private String destinationAccountId; // Account to credit
    private BigDecimal amount;
    private String currency;
    private TransactionType type;
    private String description;
    private Instant eventTime;
    private int retryCount;             // Incremented on DLT re-queue

    public enum TransactionType {
        TRANSFER, FEE, REVERSAL, SETTLEMENT
    }
}
