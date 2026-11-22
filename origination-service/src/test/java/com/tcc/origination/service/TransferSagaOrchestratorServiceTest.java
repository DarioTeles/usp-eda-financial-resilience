package com.tcc.origination.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tcc.origination.domain.model.SagaStatus;
import com.tcc.origination.domain.model.TransferSaga;
import com.tcc.origination.domain.repository.TransferSagaRepository;
import com.tcc.origination.dto.CreateTransferRequest;
import com.tcc.origination.messaging.event.*;
import com.tcc.origination.outbox.OutboxEvent;
import com.tcc.origination.outbox.OutboxRepository;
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
class TransferSagaOrchestratorServiceTest {

    @Mock
    private TransferSagaRepository sagaRepository;

    @Mock
    private OutboxRepository outboxRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private TransferSagaOrchestratorService orchestratorService;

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
    @DisplayName("Deve iniciar transferência criando Saga STARTED e evento TransferStartedEvent na Outbox")
    void shouldInitiateTransferSuccessfully() {
        // Arrange
        CreateTransferRequest request = new CreateTransferRequest(sourceAccountId, targetAccountId, new BigDecimal("100.00"));

        // Act
        TransferSaga createdSaga = orchestratorService.initiateTransfer(request);

        // Assert
        assertThat(createdSaga).isNotNull();
        assertThat(createdSaga.getStatus()).isEqualTo(SagaStatus.STARTED);
        assertThat(createdSaga.getSourceAccountId()).isEqualTo(sourceAccountId);
        assertThat(createdSaga.getTargetAccountId()).isEqualTo(targetAccountId);
        assertThat(createdSaga.getAmount()).isEqualByComparingTo("100.00");

        verify(sagaRepository, times(1)).save(any(TransferSaga.class));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository, times(1)).save(outboxCaptor.capture());
        OutboxEvent outboxEvent = outboxCaptor.getValue();

        assertThat(outboxEvent.getEventType()).isEqualTo("TransferStartedEvent");
        assertThat(outboxEvent.getAggregateType()).isEqualTo("TRANSFER_SAGA");
        assertThat(outboxEvent.getPayload()).contains(sourceAccountId.toString());
    }

    @Test
    @DisplayName("Deve atualizar Saga para DEBITED ao receber AccountDebitedEvent")
    void shouldHandleAccountDebited() {
        // Arrange
        TransferSaga saga = new TransferSaga(sagaId, sourceAccountId, targetAccountId, new BigDecimal("50.00"), SagaStatus.STARTED);
        when(sagaRepository.findById(sagaId)).thenReturn(Optional.of(saga));

        AccountDebitedEvent event = new AccountDebitedEvent(sagaId, sourceAccountId, targetAccountId, new BigDecimal("50.00"));

        // Act
        orchestratorService.handleAccountDebited(event);

        // Assert
        assertThat(saga.getStatus()).isEqualTo(SagaStatus.DEBITED);
        verify(sagaRepository).save(saga);
    }

    @Test
    @DisplayName("Deve atualizar Saga para COMPLETED ao receber AccountCreditedEvent")
    void shouldHandleAccountCredited() {
        // Arrange
        TransferSaga saga = new TransferSaga(sagaId, sourceAccountId, targetAccountId, new BigDecimal("50.00"), SagaStatus.DEBITED);
        when(sagaRepository.findById(sagaId)).thenReturn(Optional.of(saga));

        AccountCreditedEvent event = new AccountCreditedEvent(sagaId, targetAccountId, new BigDecimal("50.00"));

        // Act
        orchestratorService.handleAccountCredited(event);

        // Assert
        assertThat(saga.getStatus()).isEqualTo(SagaStatus.COMPLETED);
        verify(sagaRepository).save(saga);
    }

    @Test
    @DisplayName("Deve atualizar Saga para COMPENSATING e emitir CompensateDebitCommand na Outbox ao receber CreditFailedEvent")
    void shouldHandleCreditFailedAndTriggerCompensation() {
        // Arrange
        TransferSaga saga = new TransferSaga(sagaId, sourceAccountId, targetAccountId, new BigDecimal("50.00"), SagaStatus.DEBITED);
        when(sagaRepository.findById(sagaId)).thenReturn(Optional.of(saga));

        CreditFailedEvent event = new CreditFailedEvent(sagaId, targetAccountId, new BigDecimal("50.00"), "Simulated chaos failure");

        // Act
        orchestratorService.handleCreditFailed(event);

        // Assert
        assertThat(saga.getStatus()).isEqualTo(SagaStatus.COMPENSATING);
        verify(sagaRepository).save(saga);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent outboxEvent = outboxCaptor.getValue();

        assertThat(outboxEvent.getEventType()).isEqualTo("CompensateDebitCommand");
        assertThat(outboxEvent.getPayload()).contains("Simulated chaos failure");
    }

    @Test
    @DisplayName("Deve finalizar Saga com FAILED após compensação do débito concluída")
    void shouldHandleDebitCompensated() {
        // Arrange
        TransferSaga saga = new TransferSaga(sagaId, sourceAccountId, targetAccountId, new BigDecimal("50.00"), SagaStatus.COMPENSATING);
        when(sagaRepository.findById(sagaId)).thenReturn(Optional.of(saga));

        // Act
        orchestratorService.handleDebitCompensated(sagaId);

        // Assert
        assertThat(saga.getStatus()).isEqualTo(SagaStatus.FAILED);
        verify(sagaRepository).save(saga);
    }
}
