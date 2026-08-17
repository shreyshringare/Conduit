package dev.conduit.merchantrisk.circuit;

import dev.conduit.merchantrisk.event.CircuitEvent;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class CircuitBreakerTest {

    // threshold=0.10, window=10, cooldown=500ms
    private final CircuitBreakerConfig config = new CircuitBreakerConfig(0.10, 10, 1);

    @Test
    void oneFraudOfTenStaysClosed() {
        var cb = new MerchantCircuitBreaker(config);
        // 1 fraud, 9 good → rate = 0.10 = threshold, not > threshold → stays CLOSED
        cb.recordOutcome("m1", true);
        for (int i = 0; i < 9; i++) cb.recordOutcome("m1", false);
        assertThat(cb.isOpen("m1")).isFalse();
    }

    @Test
    void twoFraudOfTenTrips() {
        var cb = new MerchantCircuitBreaker(config);
        cb.recordOutcome("m2", true);
        cb.recordOutcome("m2", true);
        for (int i = 0; i < 8; i++) cb.recordOutcome("m2", false);
        assertThat(cb.isOpen("m2")).isTrue();
    }

    @Test
    void cooldownTransitionsToHalfOpen() throws InterruptedException {
        // cooldown=1s for this test
        var fastConfig = new CircuitBreakerConfig(0.10, 10, 1);
        var cb = new MerchantCircuitBreaker(fastConfig);
        // Trip the circuit
        cb.recordOutcome("m3", true);
        cb.recordOutcome("m3", true);
        for (int i = 0; i < 8; i++) cb.recordOutcome("m3", false);
        assertThat(cb.isOpen("m3")).isTrue();

        Thread.sleep(1100);
        assertThat(cb.isOpen("m3")).isFalse(); // HALF_OPEN
    }

    @Test
    void halfOpenNonFraudRecoversToClose() throws InterruptedException {
        var fastConfig = new CircuitBreakerConfig(0.10, 10, 1);
        var cb = new MerchantCircuitBreaker(fastConfig);
        cb.recordOutcome("m4", true);
        cb.recordOutcome("m4", true);
        for (int i = 0; i < 8; i++) cb.recordOutcome("m4", false);

        Thread.sleep(1100); // cooldown to HALF_OPEN

        cb.isOpen("m4"); // triggers OPEN → HALF_OPEN transition
        cb.recordOutcome("m4", false); // HALF_OPEN → CLOSED
        assertThat(cb.isOpen("m4")).isFalse();
    }

    @Test
    void concurrentOutcomesProduceExactlyOneOpenEvent() throws InterruptedException {
        List<CircuitEvent> events = new CopyOnWriteArrayList<>();
        var cb = new MerchantCircuitBreaker(
                new CircuitBreakerConfig(0.10, 10, 300),
                events::add
        );

        // Pre-fill 9 non-fraud to be just under window
        for (int i = 0; i < 9; i++) cb.recordOutcome("m5", false);

        // Now 50 threads all try to be the one that pushes it over
        int threads = 50;
        var latch = new CountDownLatch(threads);
        for (int i = 0; i < threads; i++) {
            Thread.ofVirtual().start(() -> {
                cb.recordOutcome("m5", true);
                latch.countDown();
            });
        }
        latch.await();

        long openEvents = events.stream()
            .filter(e -> e.newState() == CircuitState.OPEN)
            .count();
        assertThat(openEvents).isEqualTo(1);
    }
}
