package com.tcc.credit.chaos;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class ChaosInjectionService {

    private static final Logger log = LoggerFactory.getLogger(ChaosInjectionService.class);

    private final ChaosConfig chaosConfig;
    private volatile boolean simulatedFailure;
    private volatile long simulatedDelayMs;

    public ChaosInjectionService(ChaosConfig chaosConfig) {
        this.chaosConfig = chaosConfig;
    }

    @PostConstruct
    public void init() {
        this.simulatedFailure = chaosConfig.isSimulatedFailure();
        this.simulatedDelayMs = chaosConfig.getSimulatedDelayMs();
        log.info("Chaos Engine inicializada: simulatedFailure={}, simulatedDelayMs={}ms",
                simulatedFailure, simulatedDelayMs);
    }

    public void applyChaosIfEnabled() {
        if (simulatedDelayMs > 0) {
            log.warn("Chaos Engine: Aplicando atraso simulado de {}ms...", simulatedDelayMs);
            try {
                Thread.sleep(simulatedDelayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        if (simulatedFailure) {
            log.error("Chaos Engine: INJEÇÃO DE FALHA ATIVA! Lançando ChaosSimulatedException...");
            throw new ChaosSimulatedException("Chaos Engine: Falha simulada no processamento de crédito!");
        }
    }

    public boolean isSimulatedFailure() {
        return simulatedFailure;
    }

    public void setSimulatedFailure(boolean simulatedFailure) {
        this.simulatedFailure = simulatedFailure;
        log.info("Chaos Engine: simulatedFailure alterado para {}", simulatedFailure);
    }

    public long getSimulatedDelayMs() {
        return simulatedDelayMs;
    }

    public void setSimulatedDelayMs(long simulatedDelayMs) {
        this.simulatedDelayMs = simulatedDelayMs;
        log.info("Chaos Engine: simulatedDelayMs alterado para {}ms", simulatedDelayMs);
    }
}
