package com.kafkaledger.service;

import com.kafkaledger.model.AccountBalance;
import com.kafkaledger.model.LedgerEntry;
import com.kafkaledger.model.TransactionEvent;
import com.kafkaledger.repository.AccountBalanceRepository;
import com.kafkaledger.repository.LedgerEntryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Core double-entry ledger service.
 *
 * Double-Entry Rule:
 *   Every transaction creates exactly TWO ledger entries:
 *     1. DEBIT  on sourceAccountId      (money out)
 *     2. CREDIT on destinationAccountId  (money in)
 *
 *   This invariant ensures the ledger is always balanced:
 *     SUM(DEBIT) == SUM(CREDIT) at all times.
 *
 * Isolation Level: REPEATABLE_READ
 *   Prevents phantom reads during balance checks and ensures
 *   the balance we read is still valid when we write.
 *
 * Pessimistic Locking (SELECT FOR UPDATE):
 *   Applied on AccountBalance rows to prevent concurrent
 *   transactions from double-spending on the same account.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class LedgerService {

    private final LedgerEntryRepository ledgerEntryRepository;
    private final AccountBalanceRepository accountBalanceRepository;

    /**
     * Posts a double-entry transaction.
     * Acquires pessimistic locks on both accounts to prevent
     * concurrent balance corruption.
     *
     * Lock ordering: always lock lower accountId first to prevent deadlocks.
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ)
    public List<LedgerEntry> postTransaction(TransactionEvent event) {
        log.info("Posting transaction: ref={}, amount={} {}",
            event.getTransactionRef(), event.getAmount(), event.getCurrency());

        // Acquire locks in consistent order to prevent deadlocks
        String firstLock = event.getSourceAccountId().compareTo(event.getDestinationAccountId()) < 0
            ? event.getSourceAccountId() : event.getDestinationAccountId();
        String secondLock = firstLock.equals(event.getSourceAccountId())
            ? event.getDestinationAccountId() : event.getSourceAccountId();

        AccountBalance source = accountBalanceRepository
            .findByAccountIdWithLock(firstLock.equals(event.getSourceAccountId()) ? event.getSourceAccountId() : event.getDestinationAccountId())
            .orElseThrow(() -> new IllegalArgumentException("Source account not found: " + event.getSourceAccountId()));

        AccountBalance destination = accountBalanceRepository
            .findByAccountIdWithLock(secondLock.equals(event.getDestinationAccountId()) ? event.getDestinationAccountId() : event.getSourceAccountId())
            .orElseThrow(() -> new IllegalArgumentException("Destination account not found: " + event.getDestinationAccountId()));

        // Validate accounts are active
        validateAccount(source);
        validateAccount(destination);

        // Apply balance changes
        source.debit(event.getAmount());
        destination.credit(event.getAmount());

        // Persist updated balances
        accountBalanceRepository.save(source);
        accountBalanceRepository.save(destination);

        // Build double-entry ledger entries
        LedgerEntry debitEntry = LedgerEntry.builder()
            .transactionRef(event.getTransactionRef())
            .accountId(event.getSourceAccountId())
            .entryType(LedgerEntry.EntryType.DEBIT)
            .amount(event.getAmount())
            .currency(event.getCurrency())
            .runningBalance(source.getAvailableBalance())
            .status(LedgerEntry.LedgerEntryStatus.POSTED)
            .description(event.getDescription())
            .idempotencyKey(event.getIdempotencyKey() + ":DEBIT")
            .createdAt(Instant.now())
            .build();

        LedgerEntry creditEntry = LedgerEntry.builder()
            .transactionRef(event.getTransactionRef())
            .accountId(event.getDestinationAccountId())
            .entryType(LedgerEntry.EntryType.CREDIT)
            .amount(event.getAmount())
            .currency(event.getCurrency())
            .runningBalance(destination.getAvailableBalance())
            .status(LedgerEntry.LedgerEntryStatus.POSTED)
            .description(event.getDescription())
            .idempotencyKey(event.getIdempotencyKey() + ":CREDIT")
            .createdAt(Instant.now())
            .build();

        List<LedgerEntry> entries = ledgerEntryRepository.saveAll(List.of(debitEntry, creditEntry));

        log.info("Transaction posted successfully: ref={}, debit={}, credit={}",
            event.getTransactionRef(),
            source.getAvailableBalance(),
            destination.getAvailableBalance());

        return entries;
    }

    /**
     * Reverses a previously posted transaction.
     * Creates new CREDIT/DEBIT entries (not deletion) to maintain audit trail.
     */
    @Transactional(isolation = Isolation.REPEATABLE_READ)
    public List<LedgerEntry> reverseTransaction(String originalTransactionRef, String reversalRef) {
        List<LedgerEntry> originalEntries = ledgerEntryRepository
            .findByTransactionRef(originalTransactionRef);

        if (originalEntries.isEmpty()) {
            throw new IllegalArgumentException("No entries found for transaction: " + originalTransactionRef);
        }

        // Mark originals as REVERSED
        originalEntries.forEach(e -> e.setStatus(LedgerEntry.LedgerEntryStatus.REVERSED));
        ledgerEntryRepository.saveAll(originalEntries);

        // Create mirror entries (flip DEBIT -> CREDIT and vice versa)
        List<LedgerEntry> reversalEntries = originalEntries.stream().map(original -> {
            AccountBalance account = accountBalanceRepository
                .findByAccountIdWithLock(original.getAccountId())
                .orElseThrow();

            if (original.getEntryType() == LedgerEntry.EntryType.DEBIT) {
                account.credit(original.getAmount());
            } else {
                account.debit(original.getAmount());
            }
            accountBalanceRepository.save(account);

            return LedgerEntry.builder()
                .transactionRef(reversalRef)
                .accountId(original.getAccountId())
                .entryType(original.getEntryType() == LedgerEntry.EntryType.DEBIT
                    ? LedgerEntry.EntryType.CREDIT : LedgerEntry.EntryType.DEBIT)
                .amount(original.getAmount())
                .currency(original.getCurrency())
                .runningBalance(account.getAvailableBalance())
                .status(LedgerEntry.LedgerEntryStatus.POSTED)
                .description("REVERSAL of " + originalTransactionRef)
                .idempotencyKey(reversalRef + ":" + original.getEntryType().name())
                .createdAt(Instant.now())
                .build();
        }).toList();

        return ledgerEntryRepository.saveAll(reversalEntries);
    }

    private void validateAccount(AccountBalance account) {
        if (account.getAccountStatus() != AccountBalance.AccountStatus.ACTIVE) {
            throw new IllegalStateException(
                "Account %s is not active. Status: %s"
                    .formatted(account.getAccountId(), account.getAccountStatus())
            );
        }
    }
}
