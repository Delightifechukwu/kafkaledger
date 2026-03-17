package com.kafkaledger.controller;

import com.kafkaledger.model.LedgerEntry;
import com.kafkaledger.model.TransactionEvent;
import com.kafkaledger.producer.TransactionEventProducer;
import com.kafkaledger.repository.AccountBalanceRepository;
import com.kafkaledger.repository.LedgerEntryRepository;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/ledger")
@RequiredArgsConstructor
@Slf4j
public class LedgerController {

    private final TransactionEventProducer producer;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final AccountBalanceRepository accountBalanceRepository;

    /**
     * Submit a new transaction. Publishes to Kafka for async processing.
     * Returns 202 Accepted — processing is asynchronous.
     */
    @PostMapping("/transactions")
    public ResponseEntity<Map<String, String>> submitTransaction(
            @Valid @RequestBody TransactionEvent event) {

        event.setTransactionRef(UUID.randomUUID().toString());
        event.setEventTime(Instant.now());

        producer.publishTransaction(event);

        return ResponseEntity.accepted().body(Map.of(
            "status", "ACCEPTED",
            "transactionRef", event.getTransactionRef(),
            "message", "Transaction submitted for processing"
        ));
    }

    /**
     * Get all ledger entries for a transaction reference.
     */
    @GetMapping("/transactions/{transactionRef}")
    public ResponseEntity<List<LedgerEntry>> getTransactionEntries(
            @PathVariable String transactionRef) {
        List<LedgerEntry> entries = ledgerEntryRepository.findByTransactionRef(transactionRef);
        if (entries.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(entries);
    }

    /**
     * Get full ledger history for an account.
     */
    @GetMapping("/accounts/{accountId}/entries")
    public ResponseEntity<List<LedgerEntry>> getAccountLedger(
            @PathVariable String accountId) {
        return ResponseEntity.ok(
            ledgerEntryRepository.findLedgerHistoryByAccountId(accountId)
        );
    }

    /**
     * Get current balance for an account.
     */
    @GetMapping("/accounts/{accountId}/balance")
    public ResponseEntity<?> getAccountBalance(@PathVariable String accountId) {
        return accountBalanceRepository.findByAccountId(accountId)
            .map(balance -> ResponseEntity.ok(Map.of(
                "accountId", balance.getAccountId(),
                "availableBalance", balance.getAvailableBalance(),
                "ledgerBalance", balance.getLedgerBalance(),
                "currency", balance.getCurrency(),
                "status", balance.getAccountStatus()
            )))
            .orElse(ResponseEntity.notFound().build());
    }
}
