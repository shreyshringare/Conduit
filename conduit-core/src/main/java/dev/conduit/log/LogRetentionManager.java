package dev.conduit.log;

import java.io.IOException;

/**
 * WHY delete by baseOffset rather than file age:
 * Conduit's retention is offset-based (like Kafka's simplified). Age-based
 * deletion requires wall-clock timestamps embedded in segment metadata;
 * offset-based deletion is derivable from filenames alone. baseOffset is
 * already the filename — zero extra state to maintain.
 *
 * WHY never delete the active segment:
 * The active segment (highest baseOffset) is the append target. Deleting it
 * would corrupt the write path. LogRetentionManager always keeps at least
 * one segment regardless of retention settings.
 *
 * WHY NOT expose retention as a PartitionLog policy:
 * Retention decisions involve external config (retentionMessages) that
 * changes at runtime. A separate manager class lets retention policy evolve
 * (add time-based, size-based) without touching the core log append path.
 */
public class LogRetentionManager {

    private final PartitionLog log;

    public LogRetentionManager(PartitionLog log) {
        this.log = log;
    }

    /**
     * Deletes segments whose entire offset range falls below the retention window.
     *
     * <p>Retention window: [latestOffset - retentionMessages, latestOffset].
     * Any segment with baseOffset strictly less than the window start is removed.
     * The active segment is always preserved even if retentionMessages is very small.
     *
     * @param retentionMessages number of most-recent messages to retain
     */
    public void applyRetention(long retentionMessages) throws IOException {
        long latest = log.latestOffset();
        if (latest < 0) return; // nothing written yet
        long cutoffOffset = latest - retentionMessages;
        log.removeSegmentsBefore(cutoffOffset);
    }
}
