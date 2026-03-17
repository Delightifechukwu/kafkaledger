package com.kafkaledger.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UpdateTimestamp;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Tracks the current balance of an account.
 * Uses @Version for optimistic locking — prevents lost updates
 * when concurrent transactions post to the same account.
 *
 * For high-contention accounts (e.g. fee collection accounts),
 * use LedgerEntryRepository.findByAccountIdWithLock() which
 * applies SELECT FOR UPDATE (pessimistic locking).
 */
@Entity
@Table(name = "account_balances", indexes = {
    @Index(name = "idx_balance_account_id", columnList = "account_id", unique = true)
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AccountBalance {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "account_id", nullable = false, unique = true)
    private String accountId;

    @Column(name = "available_balance", nullable = false, precision = 19, scale = 4)
    private BigDecimal availableBalance;

    @Column(name = "ledger_balance", nullable = false, precision = 19, scale = 4)
    private BigDecimal ledgerBalance;

    @Column(nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(name = "account_status", nullable = false)
    private AccountStatus accountStatus;

    @UpdateTimestamp
    @Column(name = "updated_at")
    private Instant updatedAt;

    @Version
    private Long version;  // Optimistic locking — auto-incremented on every update

    public enum AccountStatus {
        ACTIVE, SUSPENDED, CLOSED
    }

    /**
     * Debit the account. Throws if insufficient funds.
     */
    public void debit(BigDecimal amount) {
        if (availableBalance.compareTo(amount) < 0) {
            throw new IllegalStateException(
                "Insufficient funds for account %s. Available: %s, Requested: %s"
                    .formatted(accountId, availableBalance, amount)
            );
        }
        this.availableBalance = this.availableBalance.subtract(amount);
        this.ledgerBalance = this.ledgerBalance.subtract(amount);
    }

    /**
     * Credit the account.
     */
    public void credit(BigDecimal amount) {
        this.availableBalance = this.availableBalance.add(amount);
        this.ledgerBalance = this.ledgerBalance.add(amount);
    }
}
