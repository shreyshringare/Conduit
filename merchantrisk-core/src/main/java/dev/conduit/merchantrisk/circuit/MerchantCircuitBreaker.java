package dev.conduit.merchantrisk.circuit;

import dev.conduit.merchantrisk.event.CircuitEvent;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * WHY AtomicReference<CircuitState> per merchant (not synchronized):
 * Each merchant has independent circuit state. Using a lock on the per-merchant
 * record would serialize all threads updating outcomes for that merchant.
 * AtomicReference + CAS allows lock-free transitions: only the thread that
 * wins the CAS publishes the CircuitEvent — exactly one CLOSED→OPEN transition
 * even under 50 concurrent threads. No double-publish, no lost event.
 *
 * WHY NOT a single global lock:
 * A global lock serializes ALL merchant circuit checks. With 10,000 merchants,
 * the lock becomes a bottleneck under even moderate concurrency.
 *
 * State machine:
 *   CLOSED  → OPEN       : fraud rate exceeds threshold after evaluationWindow outcomes
 *   OPEN    → HALF_OPEN  : cooldown expired (checked lazily on isOpen())
 *   HALF_OPEN → CLOSED   : next outcome is non-fraud
 *   HALF_OPEN → OPEN     : next outcome is fraud (re-trip immediately)
 */
public class MerchantCircuitBreaker {

    private final CircuitBreakerConfig config;
    private final Consumer<CircuitEvent> eventListener;

    // Per-merchant state
    private record MerchantRecord(
            AtomicReference<CircuitState> state,
            AtomicLong totalOutcomes,
            AtomicLong fraudOutcomes,
            AtomicLong openedAtMs
    ) {}

    private final ConcurrentHashMap<String, MerchantRecord> merchants = new ConcurrentHashMap<>();

    public MerchantCircuitBreaker(CircuitBreakerConfig config, Consumer<CircuitEvent> eventListener) {
        this.config = config;
        this.eventListener = eventListener;
    }

    public MerchantCircuitBreaker(CircuitBreakerConfig config) {
        this(config, event -> {});
    }

    public boolean isOpen(String merchantId) {
        MerchantRecord rec = merchants.get(merchantId);
        if (rec == null) return false;

        CircuitState current = rec.state().get();
        if (current == CircuitState.CLOSED) return false;

        if (current == CircuitState.OPEN) {
            long elapsed = System.currentTimeMillis() - rec.openedAtMs().get();
            if (elapsed >= (long) config.cooldownSeconds() * 1000) {
                // Transition to HALF_OPEN — CAS; if another thread already did it, fine
                rec.state().compareAndSet(CircuitState.OPEN, CircuitState.HALF_OPEN);
                return false; // let the next request probe
            }
            return true;
        }

        // HALF_OPEN: not blocked — let one probe through
        return false;
    }

    public void recordOutcome(String merchantId, boolean isFraud) {
        MerchantRecord rec = merchants.computeIfAbsent(merchantId, id -> new MerchantRecord(
                new AtomicReference<>(CircuitState.CLOSED),
                new AtomicLong(0),
                new AtomicLong(0),
                new AtomicLong(0)
        ));

        CircuitState current = rec.state().get();

        if (current == CircuitState.HALF_OPEN) {
            handleHalfOpenOutcome(merchantId, rec, isFraud);
            return;
        }

        if (isFraud) rec.fraudOutcomes().incrementAndGet();
        long total = rec.totalOutcomes().incrementAndGet();

        if (total >= config.evaluationWindow()) {
            double rate = (double) rec.fraudOutcomes().get() / total;
            if (rate > config.fraudRateThreshold()) {
                tryTrip(merchantId, rec, rate, CircuitState.CLOSED);
            }
        }
    }

    private void handleHalfOpenOutcome(String merchantId, MerchantRecord rec, boolean isFraud) {
        if (isFraud) {
            // Re-trip: HALF_OPEN → OPEN
            if (rec.state().compareAndSet(CircuitState.HALF_OPEN, CircuitState.OPEN)) {
                rec.openedAtMs().set(System.currentTimeMillis());
                double rate = fraudRate(rec);
                publishEvent(merchantId, CircuitState.HALF_OPEN, CircuitState.OPEN, rate);
            }
        } else {
            // Recover: HALF_OPEN → CLOSED
            if (rec.state().compareAndSet(CircuitState.HALF_OPEN, CircuitState.CLOSED)) {
                rec.totalOutcomes().set(0);
                rec.fraudOutcomes().set(0);
                publishEvent(merchantId, CircuitState.HALF_OPEN, CircuitState.CLOSED, 0.0);
            }
        }
    }

    private void tryTrip(String merchantId, MerchantRecord rec, double rate, CircuitState expected) {
        if (rec.state().compareAndSet(expected, CircuitState.OPEN)) {
            rec.openedAtMs().set(System.currentTimeMillis());
            publishEvent(merchantId, expected, CircuitState.OPEN, rate);
        }
    }

    private double fraudRate(MerchantRecord rec) {
        long total = rec.totalOutcomes().get();
        return total == 0 ? 0.0 : (double) rec.fraudOutcomes().get() / total;
    }

    private void publishEvent(String merchantId, CircuitState old, CircuitState next, double rate) {
        eventListener.accept(new CircuitEvent(merchantId, old, next, rate, System.currentTimeMillis()));
    }
}
