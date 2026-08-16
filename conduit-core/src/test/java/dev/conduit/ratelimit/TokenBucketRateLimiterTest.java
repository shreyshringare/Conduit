package dev.conduit.ratelimit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class TokenBucketRateLimiterTest {

    @Test
    void drainBucket() {
        var limiter = new TokenBucketRateLimiter(5, 1);
        for (int i = 0; i < 5; i++) {
            assertThat(limiter.tryAcquire()).as("call " + i).isTrue();
        }
        assertThat(limiter.tryAcquire()).isFalse();
    }

    @Test
    void refillsAfterSleep() throws InterruptedException {
        var limiter = new TokenBucketRateLimiter(10, 100);
        for (int i = 0; i < 10; i++) limiter.tryAcquire(); // drain
        Thread.sleep(110); // 110ms * 100 tok/sec = 11 tokens, capped at 10
        for (int i = 0; i < 10; i++) {
            assertThat(limiter.tryAcquire()).as("refilled call " + i).isTrue();
        }
    }

    @Test
    void capacityCapEnforced() throws InterruptedException {
        // rate=10/sec (100ms/token): loop iterations complete in <<100ms so zero refill
        // during drain/assert loops. After 1s idle, 10 tokens would accumulate at this
        // rate — cap=5 limits to 5. Identical cap logic to rate=1000; rate is lower to
        // avoid loop-iteration timing racing against the 1ms refill boundary.
        var limiter = new TokenBucketRateLimiter(5, 10);
        for (int i = 0; i < 5; i++) limiter.tryAcquire(); // drain
        Thread.sleep(1000); // 10 tokens would accumulate, capped at 5
        for (int i = 0; i < 5; i++) assertThat(limiter.tryAcquire()).as("refilled " + i).isTrue();
        assertThat(limiter.tryAcquire()).isFalse();
    }

    @Test
    void separateInstancesAreIndependent() {
        var a = new TokenBucketRateLimiter(3, 1);
        var b = new TokenBucketRateLimiter(3, 1);
        a.tryAcquire(); a.tryAcquire(); a.tryAcquire(); // drain a
        assertThat(a.tryAcquire()).isFalse();
        assertThat(b.tryAcquire()).isTrue();
    }

    @Test
    void concurrentExactly10Succeed() throws InterruptedException {
        var limiter = new TokenBucketRateLimiter(10, 1);
        int threads = 20;
        var latch = new CountDownLatch(1);
        var successCount = new AtomicInteger(0);
        var executor = Executors.newVirtualThreadPerTaskExecutor();

        for (int i = 0; i < threads; i++) {
            executor.submit(() -> {
                try { latch.await(); } catch (InterruptedException ignored) {}
                if (limiter.tryAcquire()) successCount.incrementAndGet();
            });
        }

        latch.countDown();
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertThat(successCount.get()).isEqualTo(10);
    }
}
