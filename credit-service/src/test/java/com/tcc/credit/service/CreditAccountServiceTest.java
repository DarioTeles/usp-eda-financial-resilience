package com.tcc.credit.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tcc.credit.chaos.ChaosInjectionService;
import com.tcc.credit.chaos.ChaosSimulatedException;
import com.tcc.credit.domain.model.Account;
import com.tcc.credit.domain.repository.AccountRepository;
import com.tcc.credit.outbox.OutboxEvent;
import com.tcc.credit.outbox.OutboxRepository;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CreditAccountServiceTest {

    @Mock
    private AccountRepository accountRepository;

    @Mock
    private OutboxRepository outboxRepository;

    @Mock
    private ChaosInjectionService chaosService;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private CreditAccountService creditAccountService;

    private UUID targetAccountId;
    private UUID sagaId;

    @BeforeEach
    void setUp() {
        targetAccountId = UUID.randomUUID();
        sagaId = UUID.randomUUID();
    }

    @Test
    @DisplayName("Deve creditar conta com sucesso e registrar AccountCreditedEvent na Outbox quando caos desativado")
    void shouldCreditAccountSuccessfully() {
        // Arrange
        Account account = new Account(targetAccountId, "ACC-002", BigDecimal.ZERO);
        when(accountRepository.findById(targetAccountId)).thenReturn(Optional.of(account));
        doNothing().when(chaosService).applyChaosIfEnabled();

        // Act
        creditAccountService.processCredit(sagaId, targetAccountId, new BigDecimal("150.00"));

        // Assert
        assertThat(account.getBalance()).isEqualByComparingTo("150.00");
        verify(accountRepository).save(account);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(captor.capture());

        OutboxEvent outboxEvent = captor.getValue();
        assertThat(outboxEvent.getEventType()).isEqualTo("AccountCreditedEvent");
        assertThat(outboxEvent.getPayload()).contains("150.00");
    }

    @Test
    @DisplayName("Deve lançar ChaosSimulatedException e não alterar saldo quando caos estiver ativo")
    void shouldThrowChaosExceptionWhenChaosActive() {
        // Arrange
        doThrow(new ChaosSimulatedException("Chaos active")).when(chaosService).applyChaosIfEnabled();

        // Act & Assert
        assertThatThrownBy(() -> creditAccountService.processCredit(sagaId, targetAccountId, new BigDecimal("150.00")))
                .isInstanceOf(ChaosSimulatedException.class)
                .hasMessageContaining("Chaos active");

        // Assert
        verify(accountRepository, never()).save(any());
        verify(outboxRepository, never()).save(any());
    }

    @Test
    @DisplayName("Deve registrar CreditFailedEvent na Outbox após notificação de falha irrecuperável")
    void shouldRecordCreditFailure() {
        // Arrange
        BigDecimal amount = new BigDecimal("150.00");
        String reason = "DLT Exceeded";

        // Act
        creditAccountService.recordCreditFailure(sagaId, targetAccountId, amount, reason);

        // Assert
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(captor.capture());

        OutboxEvent outboxEvent = captor.getValue();
        assertThat(outboxEvent.getEventType()).isEqualTo("CreditFailedEvent");
        assertThat(outboxEvent.getPayload()).contains("DLT Exceeded");
    }
}
