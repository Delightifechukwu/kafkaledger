package com.kafkaledger.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Represents a single entry in the double-entry ledger.
 * Every financial transaction produces exactly TWO entries:
 *   - One DEBIT entry (money leaving an account)
 *   - One CREDIT entry (money entering an account)
 *
 * This guarantees the ledger is always balanced:
 *   SUM(all DEBIT amounts) == SUM(all CREDIT amounts)
 */
@Entity
@Table(name = "ledger_entries", indexes = {
    @Index(name = "idx_ledger_account_id", columnList = "account_id"),
    @Index(name = "idx_ledger_transaction_ref", columnList = "transaction_ref"),
    @Index(name = "idx_ledger_created_at", columnList = "created_at")
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class LedgerEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "transaction_ref", nullable = false)
    private String transactionRef;

    @Column(name = "account_id", nullable = false)
    private String accountId;

    @Enumerated(EnumType.STRING)
    @Column(name = "entry_type", nullable = false)
    private EntryType entryType;  // DEBIT or CREDIT

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(nullable = false, length = 3)
    private String currency;

    @Column(name = "running_balance", precision = 19, scale = 4)
    private BigDecimal runningBalance;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private LedgerEntryStatus status;

    @Column(length = 500)
    private String description;

    @Column(name = "idempotency_key", unique = true)
    private String idempotencyKey;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Version
    private Long version;  // Optimistic locking

    public enum EntryType {
        DEBIT, CREDIT
    }

    public enum LedgerEntryStatus {
        PENDING, POSTED, FAILED, REVERSED
    }
}
