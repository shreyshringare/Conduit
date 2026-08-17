package dev.conduit.merchantrisk.circuit;

public enum CircuitState {
    CLOSED,    // Normal — all requests pass through
    OPEN,      // Tripped — requests blocked immediately
    HALF_OPEN  // Cooldown expired — next outcome decides if we recover or trip again
}
