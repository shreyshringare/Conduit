package dev.conduit.merchantrisk.velocity;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class VelocityCheckerTest {

    @Test
    void fiveCallsNotExceeded_sixthExceeds() {
        var checker = new SlidingWindowVelocityChecker(5, 60);
        for (int i = 0; i < 5; i++) {
            assertThat(checker.checkAndRecord("key1")).isFalse();
        }
        assertThat(checker.checkAndRecord("key1")).isTrue();
    }

    @Test
    void windowExpiresAndResetsCount() throws InterruptedException {
        var checker = new SlidingWindowVelocityChecker(5, 1);
        for (int i = 0; i < 5; i++) checker.checkAndRecord("key2");
        Thread.sleep(1100);
        // window expired — 5 new calls should all be false
        for (int i = 0; i < 5; i++) {
            assertThat(checker.checkAndRecord("key2")).isFalse();
        }
    }

    @Test
    void differentKeysIndependent() {
        var checker = new SlidingWindowVelocityChecker(3, 60);
        for (int i = 0; i < 3; i++) checker.checkAndRecord("keyA");
        // keyA exceeded, keyB fresh
        assertThat(checker.checkAndRecord("keyA")).isTrue();
        assertThat(checker.checkAndRecord("keyB")).isFalse();
    }

    @Test
    void concurrentCallsNoException() throws InterruptedException {
        var checker = new SlidingWindowVelocityChecker(5, 60);
        int threads = 10;
        var latch = new CountDownLatch(threads);
        var errors = new AtomicInteger(0);

        for (int i = 0; i < threads; i++) {
            Thread.ofVirtual().start(() -> {
                try {
                    checker.checkAndRecord("concurrent-key");
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await();
        assertThat(errors.get()).isZero();
    }

    @Test
    void threeCallsThenExpireThenThreeMore() throws InterruptedException {
        var checker = new SlidingWindowVelocityChecker(3, 1);
        for (int i = 0; i < 3; i++) assertThat(checker.checkAndRecord("key3")).isFalse();
        assertThat(checker.checkAndRecord("key3")).isTrue();

        Thread.sleep(1100);

        for (int i = 0; i < 3; i++) assertThat(checker.checkAndRecord("key3")).isFalse();
        assertThat(checker.checkAndRecord("key3")).isTrue();
    }
}
