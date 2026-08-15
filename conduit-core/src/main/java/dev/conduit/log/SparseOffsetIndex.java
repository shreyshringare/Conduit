package dev.conduit.log;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;

/**
 * WHY sparse index (one entry per 1000 messages):
 * Storing every offset→bytePosition mapping on disk would double write
 * amplification. A 1-in-1000 sample means at most 1000 records to scan
 * linearly in the segment after the floor lookup — well within L2 cache
 * for typical record sizes. This matches Kafka's sparse index design.
 *
 * WHY FileChannel for index writes:
 * Same as SegmentFile — we loop FileChannel.write() until the buffer
 * is drained, avoiding partial writes on busy I/O paths.
 *
 * WHY NOT TreeMap rebuilt from the segment file:
 * The sparse index is persisted in a companion .index file so that on
 * restart we restore the offset→bytePos mapping without re-scanning the
 * entire segment. Re-scanning a multi-GB segment on every broker restart
 * would add unacceptable startup latency.
 */
public class SparseOffsetIndex implements Closeable {

    private static final int INDEX_INTERVAL = 1000;
    private static final int ENTRY_SIZE = 16; // 8B offset + 8B bytePos

    private final FileChannel channel;
    private final TreeMap<Long, Long> index; // offset → bytePos in .log

    public SparseOffsetIndex(Path indexPath) throws IOException {
        this.index = new TreeMap<>();
        this.channel = FileChannel.open(indexPath,
            StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.CREATE);
        if (channel.size() > 0) {
            rebuildIndex();
        }
    }

    private void rebuildIndex() throws IOException {
        long fileSize = channel.size();
        long entries = fileSize / ENTRY_SIZE;
        ByteBuffer buf = ByteBuffer.allocate((int) fileSize);
        buf.order(ByteOrder.BIG_ENDIAN);
        channel.read(buf, 0);
        buf.flip();
        for (long i = 0; i < entries; i++) {
            long offset = buf.getLong();
            long bytePos = buf.getLong();
            index.put(offset, bytePos);
        }
    }

    /**
     * Appends an index entry every INDEX_INTERVAL messages.
     *
     * @param offset       the message offset being appended
     * @param bytePosition the byte position in the .log file where this record starts
     * @param messageCount total number of messages appended so far (1-based: first call = 1)
     */
    public void maybeAppend(long offset, long bytePosition, long messageCount) throws IOException {
        if (messageCount % INDEX_INTERVAL != 0) return;
        ByteBuffer buf = ByteBuffer.allocate(ENTRY_SIZE);
        buf.order(ByteOrder.BIG_ENDIAN);
        buf.putLong(offset);
        buf.putLong(bytePosition);
        buf.flip();
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
        index.put(offset, bytePosition);
    }

    /**
     * Returns the index entry whose offset is the greatest offset ≤ targetOffset,
     * or empty if no entry precedes targetOffset. The caller then scans linearly
     * from the returned bytePosition to find the exact record.
     */
    public Optional<Map.Entry<Long, Long>> floorEntry(long targetOffset) {
        Map.Entry<Long, Long> entry = index.floorEntry(targetOffset);
        return Optional.ofNullable(entry);
    }

    public void flush() throws IOException {
        channel.force(false);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
