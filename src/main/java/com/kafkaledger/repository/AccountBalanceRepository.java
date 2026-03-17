package com.kafkaledger.repository;

import com.kafkaledger.model.AccountBalance;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface AccountBalanceRepository extends JpaRepository<AccountBalance, UUID> {

    Optional<AccountBalance> findByAccountId(String accountId);

    /**
     * SELECT FOR UPDATE — acquires a pessimistic write lock on the row.
     * Blocks concurrent transactions from reading/modifying this account's
     * balance until the current transaction commits or rolls back.
     *
     * Use this for high-contention accounts to prevent lost updates.
     * For low-contention accounts, optimistic locking via @Version is sufficient.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM AccountBalance a WHERE a.accountId = :accountId")
    Optional<AccountBalance> findByAccountIdWithLock(@Param("accountId") String accountId);
}
