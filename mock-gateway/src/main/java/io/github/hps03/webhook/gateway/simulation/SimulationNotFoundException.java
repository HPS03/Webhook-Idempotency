package io.github.hps03.webhook.gateway.simulation;

public class SimulationNotFoundException extends RuntimeException {
    public SimulationNotFoundException(String id) {
        super("No simulation with id " + id);
    }
}
