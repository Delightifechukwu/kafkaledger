package com.kafkaledger;

import com.kafkaledger.model.AccountBalance;
import com.kafkaledger.model.LedgerEntry;
import com.kafkaledger.model.TransactionEvent;
import com.kafkaledger.repository.AccountBalanceRepository;
import com.kafkaledger.repository.LedgerEntryRepository;
import com.kafkaledger.service.LedgerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class LedgerServiceTest {

    @Mock private LedgerEntryRepository ledgerEntryRepository;
    @Mock private AccountBalanceRepository accountBalanceRepository;
    @InjectMocks private LedgerService ledgerService;

    private AccountBalance sourceAccount;
    private AccountBalance destinationAccount;
    private TransactionEvent event;

    @BeforeEach
    void setUp() {
        sourceAccount = AccountBalance.builder()
            .accountId("ACC-001")
            .availableBalance(new BigDecimal("10000.00"))
            .ledgerBalance(new BigDecimal("10000.00"))
            .currency("USD")
            .accountStatus(AccountBalance.AccountStatus.ACTIVE)
            .version(0L)
            .build();

        destinationAccount = AccountBalance.builder()
            .accountId("ACC-002")
            .availableBalance(new BigDecimal("5000.00"))
            .ledgerBalance(new BigDecimal("5000.00"))
            .currency("USD")
            .accountStatus(AccountBalance.AccountStatus.ACTIVE)
            .version(0L)
            .build();

        event = TransactionEvent.builder()
            .idempotencyKey("test-idempotency-key-001")
            .transactionRef("TXN-001")
            .sourceAccountId("ACC-001")
            .destinationAccountId("ACC-002")
            .amount(new BigDecimal("500.00"))
            .currency("USD")
            .type(TransactionEvent.TransactionType.TRANSFER)
            .description("Test transfer")
            .eventTime(Instant.now())
            .build();
    }

    @Test
    void postTransaction_shouldCreateDoubleEntryPair() {
        when(accountBalanceRepository.findByAccountIdWithLock("ACC-001"))
            .thenReturn(Optional.of(sourceAccount));
        when(accountBalanceRepository.findByAccountIdWithLock("ACC-002"))
            .thenReturn(Optional.of(destinationAccount));
        when(ledgerEntryRepository.saveAll(anyList()))
            .thenAnswer(inv -> inv.getArgument(0));

        List<LedgerEntry> entries = ledgerService.postTransaction(event);

        // Should always produce exactly 2 entries
        assertThat(entries).hasSize(2);

        LedgerEntry debit = entries.stream()
            .filter(e -> e.getEntryType() == LedgerEntry.EntryType.DEBIT)
            .findFirst().orElseThrow();
        LedgerEntry credit = entries.stream()
            .filter(e -> e.getEntryType() == LedgerEntry.EntryType.CREDIT)
            .findFirst().orElseThrow();

        // Debit on source
        assertThat(debit.getAccountId()).isEqualTo("ACC-001");
        assertThat(debit.getAmount()).isEqualByComparingTo("500.00");

        // Credit on destination
        assertThat(credit.getAccountId()).isEqualTo("ACC-002");
        assertThat(credit.getAmount()).isEqualByComparingTo("500.00");

        // Amounts must match (ledger balance invariant)
        assertThat(debit.getAmount()).isEqualByComparingTo(credit.getAmount());
    }

    @Test
    void postTransaction_shouldUpdateAccountBalances() {
        when(accountBalanceRepository.findByAccountIdWithLock("ACC-001"))
            .thenReturn(Optional.of(sourceAccount));
        when(accountBalanceRepository.findByAccountIdWithLock("ACC-002"))
            .thenReturn(Optional.of(destinationAccount));
        when(ledgerEntryRepository.saveAll(anyList()))
            .thenAnswer(inv -> inv.getArgument(0));

        ledgerService.postTransaction(event);

        assertThat(sourceAccount.getAvailableBalance()).isEqualByComparingTo("9500.00");
        assertThat(destinationAccount.getAvailableBalance()).isEqualByComparingTo("5500.00");
    }

    @Test
    void postTransaction_shouldThrowOnInsufficientFunds() {
        event.setAmount(new BigDecimal("99999.00")); // More than source balance

        when(accountBalanceRepository.findByAccountIdWithLock("ACC-001"))
            .thenReturn(Optional.of(sourceAccount));
        when(accountBalanceRepository.findByAccountIdWithLock("ACC-002"))
            .thenReturn(Optional.of(destinationAccount));

        assertThatThrownBy(() -> ledgerService.postTransaction(event))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Insufficient funds");
    }

    @Test
    void postTransaction_shouldThrowOnSuspendedAccount() {
        sourceAccount.setAccountStatus(AccountBalance.AccountStatus.SUSPENDED);

        when(accountBalanceRepository.findByAccountIdWithLock("ACC-001"))
            .thenReturn(Optional.of(sourceAccount));
        when(accountBalanceRepository.findByAccountIdWithLock("ACC-002"))
            .thenReturn(Optional.of(destinationAccount));

        assertThatThrownBy(() -> ledgerService.postTransaction(event))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("not active");
    }
}
