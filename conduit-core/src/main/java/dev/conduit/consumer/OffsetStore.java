package dev.conduit.consumer;

import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * WHY RocksDB for offset persistence:
 * Consumer group offsets must survive broker restarts. RocksDB provides
 * sub-millisecond point reads/writes on an LSM-tree, ideal for frequent
 * small per-key offset updates with rare range scans.
 *
 * WHY NOT in-memory ConcurrentHashMap:
 * In-memory state is lost on crash. Consumer groups would restart from
 * offset 0 instead of resuming from their last committed position, causing
 * message reprocessing and potential duplicate delivery.
 *
 * WHY composite key "group:topic:partition":
 * All three dimensions are needed to uniquely identify a committed offset.
 * String concatenation with a colon separator is simple and sufficient;
 * topic names and group IDs cannot contain colons per CLAUDE.md constraints.
 */
public class OffsetStore implements Closeable {

    static { RocksDB.loadLibrary(); }

    private final RocksDB db;

    public OffsetStore(String dbPath) throws IOException {
        try {
            this.db = RocksDB.open(new Options().setCreateIfMissing(true), dbPath);
        } catch (RocksDBException e) {
            throw new IOException("Failed to open RocksDB at " + dbPath, e);
        }
    }

    public void put(String group, String topic, int partition, long offset) throws IOException {
        byte[] key = key(group, topic, partition);
        byte[] value = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN).putLong(offset).array();
        try {
            db.put(key, value);
        } catch (RocksDBException e) {
            throw new IOException("Failed to write offset for " + group + ":" + topic + ":" + partition, e);
        }
    }

    public long get(String group, String topic, int partition) throws IOException {
        try {
            byte[] value = db.get(key(group, topic, partition));
            if (value == null) return -1L;
            return ByteBuffer.wrap(value).order(ByteOrder.BIG_ENDIAN).getLong();
        } catch (RocksDBException e) {
            throw new IOException("Failed to read offset for " + group + ":" + topic + ":" + partition, e);
        }
    }

    private static byte[] key(String group, String topic, int partition) {
        return (group + ":" + topic + ":" + partition).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        db.close();
    }
}
