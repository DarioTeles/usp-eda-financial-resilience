package com.tcc.credit.chaos;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/chaos")
public class ChaosController {

    private final ChaosInjectionService chaosService;

    public ChaosController(ChaosInjectionService chaosService) {
        this.chaosService = chaosService;
    }

    @GetMapping("/config")
    public ResponseEntity<Map<String, Object>> getConfig() {
        return ResponseEntity.ok(Map.of(
                "simulatedFailure", chaosService.isSimulatedFailure(),
                "simulatedDelayMs", chaosService.getSimulatedDelayMs()
        ));
    }

    @PostMapping("/config")
    public ResponseEntity<Map<String, Object>> configureChaos(@RequestBody Map<String, Object> config) {
        if (config.containsKey("simulatedFailure")) {
            chaosService.setSimulatedFailure(Boolean.parseBoolean(config.get("simulatedFailure").toString()));
        }
        if (config.containsKey("simulatedDelayMs")) {
            chaosService.setSimulatedDelayMs(Long.parseLong(config.get("simulatedDelayMs").toString()));
        }

        return ResponseEntity.ok(Map.of(
                "status", "UPDATED",
                "simulatedFailure", chaosService.isSimulatedFailure(),
                "simulatedDelayMs", chaosService.getSimulatedDelayMs()
        ));
    }
}
