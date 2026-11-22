package com.tcc.debit.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tcc.debit.domain.model.Account;
import com.tcc.debit.domain.repository.AccountRepository;
import com.tcc.debit.outbox.OutboxEvent;
import com.tcc.debit.outbox.OutboxRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DebitAccountServiceTest {

    @Mock
    private AccountRepository accountRepository;

    @Mock
    private OutboxRepository outboxRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private DebitAccountService debitAccountService;

    private UUID sourceAccountId;
    private UUID targetAccountId;
    private UUID sagaId;

    @BeforeEach
    void setUp() {
        sourceAccountId = UUID.randomUUID();
        targetAccountId = UUID.randomUUID();
        sagaId = UUID.randomUUID();
    }

    @Test
    @DisplayName("Deve debitar conta com sucesso e registrar AccountDebitedEvent na Outbox")
    void shouldDebitAccountSuccessfully() {
        // Arrange
        Account account = new Account(sourceAccountId, "ACC-001", new BigDecimal("1000.00"));
        when(accountRepository.findById(sourceAccountId)).thenReturn(Optional.of(account));

        // Act
        debitAccountService.processDebit(sagaId, sourceAccountId, targetAccountId, new BigDecimal("100.00"));

        // Assert
        assertThat(account.getBalance()).isEqualByComparingTo("900.00");
        verify(accountRepository).save(account);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(captor.capture());

        OutboxEvent outboxEvent = captor.getValue();
        assertThat(outboxEvent.getEventType()).isEqualTo("AccountDebitedEvent");
        assertThat(outboxEvent.getPayload()).contains("900.00", "AccountDebitedEvent");
    }

    @Test
    @DisplayName("Deve registrar DebitFailedEvent quando saldo for insuficiente")
    void shouldFailWhenInsufficientBalance() {
        // Arrange
        Account account = new Account(sourceAccountId, "ACC-001", new BigDecimal("50.00"));
        when(accountRepository.findById(sourceAccountId)).thenReturn(Optional.of(account));

        // Act
        debitAccountService.processDebit(sagaId, sourceAccountId, targetAccountId, new BigDecimal("100.00"));

        // Assert
        assertThat(account.getBalance()).isEqualByComparingTo("50.00");
        verify(accountRepository, never()).save(account);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(captor.capture());

        OutboxEvent outboxEvent = captor.getValue();
        assertThat(outboxEvent.getEventType()).isEqualTo("DebitFailedEvent");
        assertThat(outboxEvent.getPayload()).contains("Saldo insuficiente");
    }

    @Test
    @DisplayName("Deve processar compensação adicionando saldo de volta e gravando DebitCompensatedEvent na Outbox")
    void shouldProcessCompensationSuccessfully() {
        // Arrange
        Account account = new Account(sourceAccountId, "ACC-001", new BigDecimal("900.00"));
        when(accountRepository.findById(sourceAccountId)).thenReturn(Optional.of(account));

        // Act
        debitAccountService.processCompensation(sagaId, sourceAccountId, new BigDecimal("100.00"));

        // Assert
        assertThat(account.getBalance()).isEqualByComparingTo("1000.00");
        verify(accountRepository).save(account);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(captor.capture());

        OutboxEvent outboxEvent = captor.getValue();
        assertThat(outboxEvent.getEventType()).isEqualTo("DebitCompensatedEvent");
    }
}
