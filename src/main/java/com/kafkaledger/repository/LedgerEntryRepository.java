package com.kafkaledger.repository;

import com.kafkaledger.model.LedgerEntry;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, UUID> {

    List<LedgerEntry> findByTransactionRef(String transactionRef);

    List<LedgerEntry> findByAccountIdOrderByCreatedAtDesc(String accountId);

    Optional<LedgerEntry> findByIdempotencyKey(String idempotencyKey);

    @Query("SELECT l FROM LedgerEntry l WHERE l.accountId = :accountId ORDER BY l.createdAt DESC")
    List<LedgerEntry> findLedgerHistoryByAccountId(@Param("accountId") String accountId);
}
