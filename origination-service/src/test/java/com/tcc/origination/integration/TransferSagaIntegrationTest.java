package com.tcc.origination.integration;

import com.tcc.origination.domain.model.SagaStatus;
import com.tcc.origination.domain.model.TransferSaga;
import com.tcc.origination.domain.repository.TransferSagaRepository;
import com.tcc.origination.dto.CreateTransferRequest;
import com.tcc.origination.outbox.OutboxEvent;
import com.tcc.origination.outbox.OutboxRepository;
import com.tcc.origination.outbox.OutboxStatus;
import com.tcc.origination.service.TransferSagaOrchestratorService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = { "transfer-started", "transfer-debited", "transfer-credited", "credit-failed" })
class TransferSagaIntegrationTest {

    @Autowired
    private TransferSagaOrchestratorService orchestratorService;

    @Autowired
    private TransferSagaRepository sagaRepository;

    @Autowired
    private OutboxRepository outboxRepository;

    @Test
    @DisplayName("Teste de Integração: Iniciar transferência e validar persistência atômica da Saga e Outbox")
    void shouldPersistSagaAndOutboxAtomically() {
        // Arrange
        UUID sourceAccount = UUID.randomUUID();
        UUID targetAccount = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("250.00");
        CreateTransferRequest request = new CreateTransferRequest(sourceAccount, targetAccount, amount);

        // Act
        TransferSaga saga = orchestratorService.initiateTransfer(request);

        // Assert
        assertThat(saga).isNotNull();
        assertThat(saga.getId()).isNotNull();

        // Validar Saga no banco
        TransferSaga foundSaga = sagaRepository.findById(saga.getId()).orElse(null);
        assertThat(foundSaga).isNotNull();
        assertThat(foundSaga.getStatus()).isEqualTo(SagaStatus.STARTED);
        assertThat(foundSaga.getAmount()).isEqualByComparingTo("250.00");

        // Validar Outbox no banco
        List<OutboxEvent> events = outboxRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING);
        assertThat(events).isNotEmpty();
        OutboxEvent event = events.stream()
                .filter(e -> e.getAggregateId().equals(saga.getId().toString()))
                .findFirst()
                .orElse(null);

        assertThat(event).isNotNull();
        assertThat(event.getEventType()).isEqualTo("TransferStartedEvent");
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
    }
}
