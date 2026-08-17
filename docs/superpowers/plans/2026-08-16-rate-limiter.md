# Phase C4 — Rate Limiter

**Goal:** Token bucket rate limiter, CAS-based, packed AtomicLong (no two separate atomics).
**Gate:** `TokenBucketRateLimiterTest` — 5 cases including concurrent correctness.
**Module:** `conduit-core`
**Commits base:** `a9cf89c`

---

## Files

| # | File | Action |
|---|------|--------|
| 1 | `conduit-core/src/main/java/dev/conduit/ratelimit/RateLimitConfig.java` | Create |
| 2 | `conduit-core/src/main/java/dev/conduit/ratelimit/RateLimitExceededException.java` | Create |
| 3 | `conduit-core/src/main/java/dev/conduit/ratelimit/TokenBucketRateLimiter.java` | Create |
| 4 | `conduit-core/src/main/java/dev/conduit/ratelimit/ConnectionRateLimits.java` | Create |
| 5 | `conduit-core/src/test/java/dev/conduit/ratelimit/TokenBucketRateLimiterTest.java` | Create |

---

## Critical Design: Packed AtomicLong

CLAUDE.md mandates: tokens count + timestamp in ONE AtomicLong. Never two separate atomics (TOCTOU).

### Bit layout

```
High 32 bits: tokens * 1000   (integer units; allows fractional refill accumulation)
Low  32 bits: (int) lastRefillMs  (low 32 bits of System.currentTimeMillis(), wraps ~49 days)
```

Why ×1000? Rate is tokens/second. Refill per millisecond = rate/1000.0. Using integer math with ×1000 scale avoids floating point — `refilled_units_per_ms = rate` (exact when rate is integer tokens/sec).

### Pack/unpack helpers

```java
private static long pack(long tokens1000, long nowMs) {
    return (tokens1000 << 32) | ((int) nowMs & 0xFFFFFFFFL);
    // & 0xFFFFFFFFL prevents sign extension corrupting high bits
}

private static long unpackTokens1000(long packed) {
    return packed >>> 32;  // unsigned right shift — must be unsigned
}

private static int unpackTimestampMs(long packed) {
    return (int) packed;   // low 32 bits, sign is irrelevant (we only use delta)
}
```

### tryAcquire() CAS loop

```java
public boolean tryAcquire() {
    while (true) {
        long now = System.currentTimeMillis();
        long current = state.get();
        long tokens1000 = unpackTokens1000(current);
        int lastMs = unpackTimestampMs(current);
        
        // Elapsed ms: int subtraction handles 32-bit wrap correctly
        int elapsedMs = (int) now - lastMs;
        if (elapsedMs < 0) elapsedMs = 0;  // clock skew / same-ms guard
        
        // Refill (rate is tokens/sec = token*1000 units/ms numerically)
        long refilled = tokens1000 + (long) elapsedMs * rate;
        long capped = Math.min(refilled, (long) capacity * 1000);
        
        // Need at least 1000 units (= 1 token)
        if (capped < 1000) return false;
        
        long newTokens1000 = capped - 1000;
        long newState = pack(newTokens1000, now);
        if (state.compareAndSet(current, newState)) return true;
        // CAS failed: another thread modified state. Retry with fresh read.
    }
}
```

### Initial state

```java
// Full bucket at construction time
this.state = new AtomicLong(pack((long) capacity * 1000, System.currentTimeMillis()));
```

---

## Task 1: RateLimitConfig.java

```java
package dev.conduit.ratelimit;

/**
 * WHY record with compact constructor validation:
 * All rate limit parameters are immutable after construction. Compact
 * constructor validation ensures no invalid config can propagate deeper.
 */
public record RateLimitConfig(int capacity, int tokensPerSecond) {
    public RateLimitConfig {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        if (tokensPerSecond <= 0) throw new IllegalArgumentException("tokensPerSecond must be > 0");
    }

    public static RateLimitConfig defaults() {
        return new RateLimitConfig(100, 50);
    }
}
```

---

## Task 2: RateLimitExceededException.java

```java
package dev.conduit.ratelimit;

public class RateLimitExceededException extends RuntimeException {
    private final long retryAfterMs;

    public RateLimitExceededException(long retryAfterMs) {
        super("Rate limit exceeded. Retry after " + retryAfterMs + "ms.");
        this.retryAfterMs = retryAfterMs;
    }

    public long retryAfterMs() {
        return retryAfterMs;
    }
}
```

---

## Task 3: TokenBucketRateLimiter.java

```java
package dev.conduit.ratelimit;

import java.util.concurrent.atomic.AtomicLong;

/**
 * WHY packed AtomicLong (tokens*1000 in high 32 bits, timestamp in low 32 bits):
 * A token bucket needs to read current tokens AND the last-refill timestamp
 * atomically. Using two separate AtomicLongs creates a TOCTOU window: another
 * thread can refill between the two reads, causing a double-refill. Packing
 * both values into one long makes the read-compute-write CAS loop truly atomic.
 *
 * WHY tokens * 1000 (fixed-point scale):
 * Rate is tokens/second. Refill per millisecond = rate/1000. Using integer
 * arithmetic with a ×1000 scale avoids floating point accumulation errors —
 * refilled_units_per_ms = rate (exact integer, no rounding).
 *
 * WHY 32-bit timestamp (wraps every ~49 days):
 * We only need elapsed time deltas, not absolute timestamps. Java int subtraction
 * handles two's complement wrap correctly, so `(int)now - lastMs` gives the right
 * delta even across a 32-bit overflow boundary, as long as the delta is < 49 days.
 */
public class TokenBucketRateLimiter {

    private final int capacity;   // max tokens
    private final int rate;       // tokens per second (= token*1000 units per ms)
    private final AtomicLong state; // packed: high32=tokens*1000, low32=(int)nowMs

    public TokenBucketRateLimiter(int capacity, int tokensPerSecond) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        if (tokensPerSecond <= 0) throw new IllegalArgumentException("tokensPerSecond must be > 0");
        this.capacity = capacity;
        this.rate = tokensPerSecond;
        this.state = new AtomicLong(pack((long) capacity * 1000, System.currentTimeMillis()));
    }

    public TokenBucketRateLimiter(RateLimitConfig config) {
        this(config.capacity(), config.tokensPerSecond());
    }

    public boolean tryAcquire() {
        while (true) {
            long now = System.currentTimeMillis();
            long current = state.get();
            long tokens1000 = current >>> 32;
            int lastMs = (int) current;

            int elapsedMs = (int) now - lastMs;
            if (elapsedMs < 0) elapsedMs = 0;

            long refilled = tokens1000 + (long) elapsedMs * rate;
            long capped = Math.min(refilled, (long) capacity * 1000);

            if (capped < 1000) return false;

            long newTokens1000 = capped - 1000;
            long newState = pack(newTokens1000, now);
            if (state.compareAndSet(current, newState)) return true;
        }
    }

    private static long pack(long tokens1000, long nowMs) {
        return (tokens1000 << 32) | ((int) nowMs & 0xFFFFFFFFL);
    }
}
```

---

## Task 4: ConnectionRateLimits.java

```java
package dev.conduit.ratelimit;

/**
 * WHY separate produce + fetch limiters:
 * Produce and fetch have different throughput characteristics. Separating
 * their rate limits allows tuning each independently without shared state.
 */
public record ConnectionRateLimits(
    TokenBucketRateLimiter produce,
    TokenBucketRateLimiter fetch
) {
    public ConnectionRateLimits {
        if (produce == null) throw new IllegalArgumentException("produce limiter must not be null");
        if (fetch == null) throw new IllegalArgumentException("fetch limiter must not be null");
    }

    public static ConnectionRateLimits from(RateLimitConfig config) {
        return new ConnectionRateLimits(
            new TokenBucketRateLimiter(config),
            new TokenBucketRateLimiter(config)
        );
    }
}
```

---

## Task 5: TokenBucketRateLimiterTest.java

```java
package dev.conduit.ratelimit;

import org.junit.jupiter.api.Test;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.assertj.core.api.Assertions.*;

class TokenBucketRateLimiterTest {

    // Gate test 1: capacity=5, rate=1/sec → 5 true, 6th false (no sleep)
    @Test
    void drainBucket() {
        var limiter = new TokenBucketRateLimiter(5, 1);
        for (int i = 0; i < 5; i++) {
            assertThat(limiter.tryAcquire()).isTrue();
        }
        assertThat(limiter.tryAcquire()).isFalse();
    }

    // Gate test 2: capacity=10, rate=100/sec → drain, sleep 110ms, 10 more all true
    @Test
    void refillsAfterSleep() throws InterruptedException {
        var limiter = new TokenBucketRateLimiter(10, 100);
        for (int i = 0; i < 10; i++) limiter.tryAcquire(); // drain
        Thread.sleep(110); // 110ms * 100 tokens/sec = 11 tokens, capped at 10
        for (int i = 0; i < 10; i++) {
            assertThat(limiter.tryAcquire()).isTrue();
        }
    }

    // Gate test 3: capacity=5, rate=1000/sec → idle 1 second, still only 5 tokens (cap enforced)
    @Test
    void capacityCapEnforced() throws InterruptedException {
        var limiter = new TokenBucketRateLimiter(5, 1000);
        // Drain all 5
        for (int i = 0; i < 5; i++) assertThat(limiter.tryAcquire()).isTrue();
        assertThat(limiter.tryAcquire()).isFalse();
        // Wait 1 second: would refill 1000 tokens but capped at 5
        Thread.sleep(1000);
        // Exactly 5 available
        for (int i = 0; i < 5; i++) assertThat(limiter.tryAcquire()).isTrue();
        assertThat(limiter.tryAcquire()).isFalse();
    }

    // Gate test 4: two separate instances don't share state
    @Test
    void separateInstancesAreIndependent() {
        var a = new TokenBucketRateLimiter(3, 1);
        var b = new TokenBucketRateLimiter(3, 1);
        a.tryAcquire(); a.tryAcquire(); a.tryAcquire(); // drain a
        assertThat(a.tryAcquire()).isFalse();
        assertThat(b.tryAcquire()).isTrue(); // b unaffected
    }

    // Gate test 5: 20 threads, capacity=10 → exactly 10 return true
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

        latch.countDown(); // release all threads simultaneously
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertThat(successCount.get()).isEqualTo(10);
    }
}
```

---

## Toolchain

```
cmd /c "set JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.12.8-hotspot&& C:\tools\apache-maven-3.9.9\bin\mvn.cmd <args>"
```

Compile: `mvn clean compile -pl conduit-core`
Gate: `mvn test -pl conduit-core -Dtest=TokenBucketRateLimiterTest`
Regression: `mvn test -pl conduit-core -Dtest=SegmentFileTest,PartitionLogTest,TokenBucketRateLimiterTest`

---

## Commit

```
git add conduit-core/src/main/java/dev/conduit/ratelimit/ \
        conduit-core/src/test/java/dev/conduit/ratelimit/TokenBucketRateLimiterTest.java
git commit -m "feat(ratelimit): add TokenBucketRateLimiter with packed AtomicLong CAS"
```

---

## Definition of Done

- [ ] WHY comment on `TokenBucketRateLimiter` covers: packed AtomicLong reason, ×1000 scale reason, 32-bit timestamp reason
- [ ] Single `AtomicLong state` field — no second AtomicLong or AtomicInteger for tokens or timestamp
- [ ] `pack()` uses `& 0xFFFFFFFFL` to prevent sign extension
- [ ] `unpackTokens1000()` uses `>>>` (unsigned), not `>>`
- [ ] `elapsedMs < 0` guard present (clock skew)
- [ ] All 5 gate tests pass including concurrent test (exactly 10 of 20 threads)
- [ ] Regression: SegmentFileTest + PartitionLogTest still green
- [ ] Reactor compile green
- [ ] Committed
