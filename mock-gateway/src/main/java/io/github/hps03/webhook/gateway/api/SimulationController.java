package io.github.hps03.webhook.gateway.api;

import io.github.hps03.webhook.gateway.api.dto.SimulationRequest;
import io.github.hps03.webhook.gateway.api.dto.SimulationStatusResponse;
import io.github.hps03.webhook.gateway.simulation.SimulationRun;
import io.github.hps03.webhook.gateway.simulation.SimulationService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;

@RestController
@RequestMapping("/simulations")
public class SimulationController {

    private final SimulationService simulationService;

    public SimulationController(SimulationService simulationService) {
        this.simulationService = simulationService;
    }

    /** 202 Accepted + Location: a simulation can run for minutes, so the client polls for status. */
    @PostMapping
    public ResponseEntity<SimulationStatusResponse> start(@Valid @RequestBody SimulationRequest request) {
        SimulationRun run = simulationService.start(request);
        return ResponseEntity.accepted()
                .location(URI.create("/simulations/" + run.id()))
                .body(run.toResponse());
    }

    @GetMapping("/{id}")
    public SimulationStatusResponse status(@PathVariable String id) {
        return simulationService.get(id).toResponse();
    }
}
