package dev.conduit.log;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * WHY PartitionLog owns the segment roll and index:
 * A single SegmentFile is bounded (isFull()). PartitionLog acts as the
 * log manager: it selects the active segment for writes and uses baseOffset
 * comparison to find which segment contains a given offset, then delegates
 * to that segment's MappedByteBuffer readAt().
 *
 * WHY scan segments in reverse for readAt():
 * The active segment (last) is the most-frequently-read target. A reverse
 * scan finds it in O(1) for the common case and degrades to O(segments)
 * only for reads on old segments — acceptable given segment counts stay low.
 *
 * WHY NOT store the active segment offset boundary in PartitionLog:
 * The segment's own isFull() check (channel.size() >= maxSizeBytes) is the
 * single source of truth for roll decisions. Duplicating the boundary in
 * PartitionLog would create a two-variable invariant that could drift after
 * a crash-recovery reload.
 */
public class PartitionLog implements Closeable {

    private final Path logDir;
    private final int maxSegmentBytes;
    private final List<SegmentFile> segments;
    private long nextOffset;

    public PartitionLog(Path logDir, int maxSegmentBytes) throws IOException {
        this.logDir = logDir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.segments = new ArrayList<>();
        this.nextOffset = 0;
        Files.createDirectories(logDir);
        loadExistingSegments();
        if (segments.isEmpty()) {
            segments.add(new SegmentFile(segmentPath(0L), 0L, maxSegmentBytes));
        }
    }

    private void loadExistingSegments() throws IOException {
        List<Path> logFiles = new ArrayList<>();
        try (var stream = Files.list(logDir)) {
            stream.filter(p -> p.getFileName().toString().endsWith(".log"))
                  .sorted()
                  .forEach(logFiles::add);
        }
        for (Path logFile : logFiles) {
            String name = logFile.getFileName().toString();
            long baseOffset = Long.parseLong(name.replace(".log", ""));
            SegmentFile seg = new SegmentFile(logFile, baseOffset, maxSegmentBytes);
            segments.add(seg);
        }
        if (!segments.isEmpty()) {
            rebuildNextOffset();
        }
    }

    /**
     * Scans all segments to reconstruct nextOffset after a restart.
     * O(total messages in all segments) — acceptable since this runs once at startup.
     */
    private void rebuildNextOffset() throws IOException {
        for (SegmentFile seg : segments) {
            long maxOff = scanMaxOffset(seg);
            if (maxOff >= nextOffset) {
                nextOffset = maxOff + 1;
            }
        }
    }

    /**
     * Reads sequentially from seg.baseOffset() until readAt() throws,
     * returning the highest offset found (-1 if the segment is empty).
     */
    private long scanMaxOffset(SegmentFile seg) throws IOException {
        long offset = seg.baseOffset();
        long lastFound = offset - 1;
        while (true) {
            try {
                seg.readAt(offset);
                lastFound = offset;
                offset++;
            } catch (IllegalArgumentException e) {
                break;
            }
        }
        return lastFound;
    }

    public long append(byte[] payload) throws IOException {
        long offset = nextOffset++;
        SegmentFile active = segments.get(segments.size() - 1);
        if (active.isFull()) {
            active = rollNewSegment(offset);
        }
        active.append(offset, payload);
        return offset;
    }

    private SegmentFile rollNewSegment(long baseOffset) throws IOException {
        SegmentFile seg = new SegmentFile(segmentPath(baseOffset), baseOffset, maxSegmentBytes);
        segments.add(seg);
        return seg;
    }

    public byte[] readAt(long offset) throws IOException {
        // Reverse scan: active segment (last) is most common read target.
        for (int i = segments.size() - 1; i >= 0; i--) {
            SegmentFile seg = segments.get(i);
            if (seg.baseOffset() <= offset) {
                return seg.readAt(offset);
            }
        }
        throw new IllegalArgumentException("Offset not found in any segment: " + offset);
    }

    public int segmentCount() {
        return segments.size();
    }

    public long latestOffset() {
        return nextOffset - 1;
    }

    /**
     * Deletes segments whose baseOffset is strictly less than cutoffOffset,
     * always preserving at least one segment (the active write target).
     *
     * WHY iterator-based removal (not index-based):
     * Removing by index while iterating produces ConcurrentModificationException.
     * An explicit Iterator allows safe structural modification via it.remove().
     * The segments list is ordered by baseOffset ascending, so we stop at the
     * first segment that should be kept.
     */
    void removeSegmentsBefore(long cutoffOffset) throws IOException {
        Iterator<SegmentFile> it = segments.iterator();
        while (it.hasNext()) {
            SegmentFile seg = it.next();
            // Always keep the last segment — check before removal so we never
            // remove the element that makes segments.size() drop to 0.
            if (segments.size() <= 1) break;
            if (seg.baseOffset() < cutoffOffset) {
                seg.close();
                Files.deleteIfExists(segmentPath(seg.baseOffset()));
                it.remove();
            } else {
                // Segments are sorted; nothing further qualifies.
                break;
            }
        }
    }

    Path logDir() {
        return logDir;
    }

    private Path segmentPath(long baseOffset) {
        return logDir.resolve(String.format("%020d.log", baseOffset));
    }

    @Override
    public void close() throws IOException {
        for (SegmentFile seg : segments) {
            seg.close();
        }
    }
}
