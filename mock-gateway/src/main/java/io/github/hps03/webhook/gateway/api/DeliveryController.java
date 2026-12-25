package io.github.hps03.webhook.gateway.api;

import io.github.hps03.webhook.gateway.api.dto.SendEventRequest;
import io.github.hps03.webhook.gateway.simulation.SimulationService;
import io.github.hps03.webhook.gateway.simulation.SimulationService.ManualDeliveryResult;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/deliveries")
public class DeliveryController {

    private final SimulationService simulationService;

    public DeliveryController(SimulationService simulationService) {
        this.simulationService = simulationService;
    }

    /** Synchronous: returns once every copy has been delivered (or given up on). */
    @PostMapping
    public ManualDeliveryResult send(@Valid @RequestBody SendEventRequest request) {
        return simulationService.sendManual(request);
    }
}
