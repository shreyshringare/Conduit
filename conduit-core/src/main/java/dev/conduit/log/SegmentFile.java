package dev.conduit.log;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.TreeMap;

/**
 * WHY FileChannel + MappedByteBuffer:
 * FileChannel.write() lets us loop until every byte is drained — the only
 * safe append primitive on NIO channels. MappedByteBuffer maps the segment
 * into virtual address space for O(1) reads once the OS page-faults the
 * data in, avoiding a kernel→userspace copy on every readAt() call.
 *
 * WHY NOT FileOutputStream / Files.write() / RandomAccessFile:
 * FileOutputStream wraps FileChannel but hides it, making force() and
 * MappedByteBuffer impossible to obtain. Files.write() atomically replaces
 * the file — fatal for an append-only log. RandomAccessFile has no MMap API.
 *
 * WHY in-memory offsetIndex (TreeMap&lt;Long, Long&gt;):
 * On-disk records are variable-length, so finding offset N by scanning from
 * byte 0 is O(n). A TreeMap&lt;offset, bytePosition&gt; maintained in memory makes
 * readAt() O(log n) and is rebuilt by scanning the MappedByteBuffer when a
 * SegmentFile is reopened on an existing file.
 */
public class SegmentFile implements Closeable {

    private final FileChannel channel;
    private final long baseOffset;
    private final int maxSizeBytes;
    private final TreeMap<Long, Long> offsetIndex; // offset → byte position in file

    public SegmentFile(Path path, long baseOffset, int maxSizeBytes) throws IOException {
        this.baseOffset = baseOffset;
        this.maxSizeBytes = maxSizeBytes;
        this.offsetIndex = new TreeMap<>();
        this.channel = FileChannel.open(path,
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.CREATE);
        if (channel.size() > 0) {
            rebuildIndex();
        }
    }

    public void append(long offset, byte[] payload) throws IOException {
        long bytePos = channel.size();
        ByteBuffer buf = ByteBuffer.allocate(12 + payload.length);
        buf.order(ByteOrder.BIG_ENDIAN);
        buf.putLong(offset);
        buf.putInt(payload.length);
        buf.put(payload);
        buf.flip();
        while (buf.hasRemaining()) {       // loop until fully drained
            channel.write(buf);
        }
        offsetIndex.put(offset, bytePos);
    }

    public byte[] readAt(long offset) throws IOException {
        Long bytePos = offsetIndex.get(offset);
        if (bytePos == null) throw new IllegalArgumentException("Offset not in segment: " + offset);
        long fileSize = channel.size();
        MappedByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, bytePos, fileSize - bytePos);
        buf.order(ByteOrder.BIG_ENDIAN);
        long storedOffset = buf.getLong();
        if (storedOffset != offset) throw new IOException("Index corruption: expected " + offset + " got " + storedOffset);
        int length = buf.getInt();
        byte[] payload = new byte[length];
        buf.get(payload);
        return payload;
    }

    public boolean isFull() throws IOException {
        return channel.size() >= maxSizeBytes;
    }

    public void flush() throws IOException {
        channel.force(true);
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long size() throws IOException {
        return channel.size();
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    private void rebuildIndex() throws IOException {
        long fileSize = channel.size();
        MappedByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, 0, fileSize);
        buf.order(ByteOrder.BIG_ENDIAN);
        while (buf.remaining() >= 12) {
            long pos = buf.position();
            long offset = buf.getLong();
            int length = buf.getInt();
            if (length < 0 || length > buf.remaining()) break;
            offsetIndex.put(offset, pos);
            buf.position((int) pos + 12 + length);
        }
    }
}
