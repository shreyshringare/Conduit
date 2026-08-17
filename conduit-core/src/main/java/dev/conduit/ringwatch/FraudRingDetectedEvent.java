package dev.conduit.ringwatch;

import java.util.Set;

/**
 * Published to the fraud.alerts topic when a ring is detected.
 * Published to fraud.alerts.dlq on serialization failure — never silently dropped.
 */
public record FraudRingDetectedEvent(FraudRing ring, int size, double totalFlow, long detectedAtMs) {
    public FraudRingDetectedEvent {
        if (ring == null) throw new IllegalArgumentException("ring must not be null");
    }
}
