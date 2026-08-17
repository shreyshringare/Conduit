package dev.conduit.merchantrisk.velocity;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * WHY AtomicLong[] circular buffer (not synchronized list):
 * A synchronized list requires locking on every read and write, serializing
 * all velocity checks for a given key. The CAS circular buffer stores N
 * timestamps as epoch-milliseconds in a fixed array. checkAndRecord() claims
 * a slot with CAS, writes the current timestamp, then counts slots whose
 * timestamps fall within the window — no lock held during the count.
 *
 * WHY not ConcurrentHashMap<String, LongAdder>:
 * A count-only structure can't implement a sliding window — it accumulates
 * forever. The circular buffer allows old entries to be overwritten; the
 * count is derived by scanning for timestamps within [now - windowMs, now].
 *
 * WHY packed slot index and timestamp in one AtomicLong:
 * We don't do that here — the slot claim is separate from the timestamp write.
 * Each slot is one AtomicLong holding a timestamp. The "slot selection" uses
 * an AtomicLong counter (modulo maxCount) to pick the next slot CAS-free.
 * Concurrent writers may overwrite each other's slot — the window scan is
 * still correct because old timestamps are simply evicted earlier.
 */
public class SlidingWindowVelocityChecker {

    private final int maxCount;
    private final long windowMs;

    // Per-key: fixed-size circular buffer of timestamps (epoch ms), plus a write pointer
    private final ConcurrentHashMap<String, AtomicLong[]> windows = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> pointers = new ConcurrentHashMap<>();

    public SlidingWindowVelocityChecker(int maxCount, int windowSeconds) {
        if (maxCount <= 0) throw new IllegalArgumentException("maxCount must be > 0");
        if (windowSeconds <= 0) throw new IllegalArgumentException("windowSeconds must be > 0");
        this.maxCount = maxCount;
        this.windowMs = (long) windowSeconds * 1000;
    }

    /**
     * Records one event for key and returns true if the window is NOW exceeded.
     * The event is always recorded — the caller decides what to do on exceed.
     */
    public boolean checkAndRecord(String key) {
        AtomicLong[] buf = windows.computeIfAbsent(key, k -> {
            AtomicLong[] b = new AtomicLong[maxCount];
            for (int i = 0; i < maxCount; i++) b[i] = new AtomicLong(0);
            return b;
        });
        AtomicLong ptr = pointers.computeIfAbsent(key, k -> new AtomicLong(0));

        long now = System.currentTimeMillis();
        long cutoff = now - windowMs;

        // Count events in window BEFORE recording — determines if this event exceeds the limit
        int count = 0;
        for (AtomicLong ts : buf) {
            if (ts.get() > cutoff) count++;
        }
        boolean exceeded = count >= maxCount;

        // Always record the event (caller decides whether to act on exceeded)
        long slot = ptr.getAndIncrement() % maxCount;
        buf[(int) slot].set(now);

        return exceeded;
    }
}
