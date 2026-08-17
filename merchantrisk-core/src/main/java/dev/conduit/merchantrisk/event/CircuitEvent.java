package dev.conduit.merchantrisk.event;

import dev.conduit.merchantrisk.circuit.CircuitState;

public record CircuitEvent(
        String merchantId,
        CircuitState oldState,
        CircuitState newState,
        double fraudRate,
        long timestamp
) {}
