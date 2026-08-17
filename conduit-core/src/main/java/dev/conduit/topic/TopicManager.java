package dev.conduit.topic;

import dev.conduit.log.PartitionLog;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * WHY ConcurrentHashMap for the topic registry:
 * Topics are created infrequently but looked up on every produce/fetch
 * (the hot path). ConcurrentHashMap provides lock-free reads via volatile
 * segment reads — no synchronization needed on the read path, which avoids
 * any contention between the thousands of concurrent virtual-thread handlers.
 *
 * WHY auto-create on first produce (getOrCreate):
 * Kafka-style auto-topic-creation lowers friction for single-node dev use.
 * Explicit createTopic is still available for partitioned topics.
 *
 * WHY NOT a synchronized Map:
 * A synchronized Map would serialize every produce and fetch through a single
 * monitor, defeating the purpose of virtual-thread-per-connection concurrency.
 */
public class TopicManager {

    private final ConcurrentHashMap<String, PartitionLog> logs = new ConcurrentHashMap<>();
    private final String baseLogDir;
    private final int maxSegmentBytes;

    public TopicManager(String baseLogDir, int maxSegmentBytes) {
        this.baseLogDir = baseLogDir;
        this.maxSegmentBytes = maxSegmentBytes;
    }

    /**
     * Explicitly create a topic with the given partition count.
     * No-op for partitions that already exist.
     */
    public void createTopic(String topic, int partitions) throws IOException {
        for (int p = 0; p < partitions; p++) {
            String key = key(topic, p);
            if (!logs.containsKey(key)) {
                Path logDir = Path.of(baseLogDir, topic + "-" + p);
                // computeIfAbsent with checked exception requires this try-catch pattern
                PartitionLog log = new PartitionLog(logDir, maxSegmentBytes);
                logs.putIfAbsent(key, log);
            }
        }
    }

    /** Look up an existing PartitionLog — returns null if the topic/partition has not been created. */
    public PartitionLog getPartitionLog(String topic, int partition) {
        return logs.get(key(topic, partition));
    }

    /**
     * Auto-create a single-partition topic on first produce if it does not exist.
     * Uses putIfAbsent to be safe under concurrent first-produce from multiple virtual threads.
     */
    public PartitionLog getOrCreate(String topic, int partition) throws IOException {
        String k = key(topic, partition);
        PartitionLog existing = logs.get(k);
        if (existing != null) return existing;

        Path logDir = Path.of(baseLogDir, topic + "-" + partition);
        PartitionLog created = new PartitionLog(logDir, maxSegmentBytes);
        PartitionLog raced = logs.putIfAbsent(k, created);
        if (raced != null) {
            // Another virtual thread won the race — close the duplicate we just created.
            created.close();
            return raced;
        }
        return created;
    }

    public List<String> listTopics() {
        List<String> topics = new ArrayList<>();
        for (String k : logs.keySet()) {
            // key format: "topic-partition" — strip the trailing "-<partition>" suffix
            int lastDash = k.lastIndexOf('-');
            if (lastDash > 0) {
                String t = k.substring(0, lastDash);
                if (!topics.contains(t)) topics.add(t);
            }
        }
        return topics;
    }

    public int topicCount() {
        return listTopics().size();
    }

    public void close() throws IOException {
        for (PartitionLog log : logs.values()) {
            log.close();
        }
    }

    private static String key(String topic, int partition) {
        return topic + "-" + partition;
    }
}
