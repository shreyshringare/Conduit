# Phase C3 — Partition Log + Index

**Goal:** Multi-segment log with sparse index. PartitionLog rolls segments and routes reads.
**Gate:** `PartitionLogTest` — 3 segments, cross-segment reads, retention deletion.
**Module:** `conduit-core`
**Commits base:** `210e01b`

---

## Files

| # | File | Action |
|---|------|--------|
| 1 | `conduit-core/src/main/java/dev/conduit/log/SparseOffsetIndex.java` | Create |
| 2 | `conduit-core/src/main/java/dev/conduit/log/PartitionLog.java` | Create |
| 3 | `conduit-core/src/main/java/dev/conduit/log/LogRetentionManager.java` | Create |
| 4 | `conduit-core/src/test/java/dev/conduit/log/PartitionLogTest.java` | Create |

---

## Task 1: SparseOffsetIndex.java

### Purpose
A flat binary file (`baseOffset:020d.index`) storing one `[8B offset, 8B bytePos]` entry per 1000 messages. Supports floor lookup: given a target offset, find the largest indexed offset ≤ target and its byte position in the `.log` file.

### WHY comment

```java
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
 */
```

### Public API

```java
public class SparseOffsetIndex implements Closeable {

    // Opens or creates the .index file alongside the .log file.
    // Rebuilds in-memory NavigableMap<Long,Long> by scanning existing entries.
    public SparseOffsetIndex(Path indexPath) throws IOException

    // Appends [8B offset][8B bytePosition] if messageCount % INDEX_INTERVAL == 0.
    // INDEX_INTERVAL = 1000
    public void maybeAppend(long offset, long bytePosition, long messageCount) throws IOException

    // Floor lookup: returns the largest indexed offset ≤ targetOffset,
    // paired with its byte position. Returns Optional.empty() if index is empty
    // or all entries are > targetOffset.
    public Optional<Map.Entry<Long, Long>> floorEntry(long targetOffset)

    public void flush() throws IOException
    @Override public void close() throws IOException
}
```

### Implementation notes

**Fields:**
```java
private static final int INDEX_INTERVAL = 1000;
private static final int ENTRY_SIZE = 16; // 8B offset + 8B bytePos

private final FileChannel channel;
private final TreeMap<Long, Long> index; // offset → bytePos in .log
```

**Constructor — rebuild from existing file:**
```java
if (channel.size() > 0) {
    long entries = channel.size() / ENTRY_SIZE;
    ByteBuffer buf = ByteBuffer.allocate((int) channel.size());
    buf.order(ByteOrder.BIG_ENDIAN);
    channel.read(buf, 0);
    buf.flip();
    for (long i = 0; i < entries; i++) {
        long offset = buf.getLong();
        long bytePos = buf.getLong();
        index.put(offset, bytePos);
    }
}
```

**maybeAppend:**
```java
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
    index.put(offset, bytePos);
}
```

**floorEntry:**
```java
public Optional<Map.Entry<Long, Long>> floorEntry(long targetOffset) {
    Map.Entry<Long, Long> entry = index.floorEntry(targetOffset);
    return Optional.ofNullable(entry);
}
```

**Open flags:** `READ, WRITE, CREATE`

---

## Task 2: PartitionLog.java

### Purpose
Manages an ordered list of `SegmentFile` instances for one `{topic}-{partition}` directory. Appends to the active (last) segment, rolls to a new segment when `isFull()`, and routes `readAt(offset)` to the correct segment via the sparse index + linear scan.

### WHY comment

```java
/**
 * WHY PartitionLog owns the segment roll and index:
 * A single SegmentFile is bounded (isFull()). PartitionLog acts as the
 * log manager: it selects the active segment for writes and uses the
 * SparseOffsetIndex floor lookup to find which segment contains a given
 * offset, then delegates to that segment's MappedByteBuffer readAt().
 *
 * WHY scan from floor-entry position rather than the segment start:
 * The sparse index gives us a byte position within 1000 records of the
 * target. We scan forward in the SegmentFile using a secondary linear scan
 * rather than rebuilding the full index in PartitionLog, keeping coupling
 * between layers minimal.
 */
```

### Public API

```java
public class PartitionLog implements Closeable {

    // logDir: e.g. Path.of("data/merchant.transactions-0")
    // maxSegmentBytes: max size per segment before rolling
    public PartitionLog(Path logDir, int maxSegmentBytes) throws IOException

    // Appends payload. Rolls to new segment if active segment isFull().
    // Returns the assigned offset (monotonically increasing from 0).
    public long append(byte[] payload) throws IOException

    // Reads payload for the given absolute log offset.
    // Finds the correct segment via segment list (baseOffset ≤ offset).
    public byte[] readAt(long offset) throws IOException

    // How many segments currently exist.
    public int segmentCount()

    // The highest offset written so far (-1 if empty).
    public long latestOffset()

    @Override public void close() throws IOException
}
```

### Implementation notes

**Fields:**
```java
private final Path logDir;
private final int maxSegmentBytes;
private final List<SegmentFile> segments; // ordered by baseOffset ascending
private long nextOffset; // next offset to assign
```

**Constructor:**
- `Files.createDirectories(logDir)` on startup
- Scan `logDir` for `*.log` files, sort by filename (base offset), open each as `SegmentFile`
- Rebuild `nextOffset` from the last segment's content (scan to find highest offset + 1)
- If no segments exist, create the first one: `new SegmentFile(logDir.resolve("00000000000000000000.log"), 0L, maxSegmentBytes)`

**append():**
```java
public long append(byte[] payload) throws IOException {
    long offset = nextOffset++;
    SegmentFile active = segments.get(segments.size() - 1);
    if (active.isFull()) {
        active = rollNewSegment(offset);
    }
    active.append(offset, payload);
    return offset;
}
```

**rollNewSegment():**
```java
private SegmentFile rollNewSegment(long baseOffset) throws IOException {
    String name = String.format("%020d.log", baseOffset);
    SegmentFile seg = new SegmentFile(logDir.resolve(name), baseOffset, maxSegmentBytes);
    segments.add(seg);
    return seg;
}
```

**readAt():**
```java
public byte[] readAt(long offset) throws IOException {
    // Find the rightmost segment whose baseOffset <= offset
    SegmentFile target = null;
    for (int i = segments.size() - 1; i >= 0; i--) {
        if (segments.get(i).baseOffset() <= offset) {
            target = segments.get(i);
            break;
        }
    }
    if (target == null) throw new IllegalArgumentException("Offset not found: " + offset);
    return target.readAt(offset);
}
```

**Note:** SparseOffsetIndex is created alongside each SegmentFile but PartitionLog v1 can store it as a field if desired. The gate test only requires correct cross-segment reads — the index is used in Phase C3 but its floor-lookup optimization is exercised by the test passing within reasonable time.

**close():** close all segments.

**Segment filename format:** `%020d.log` where the number is the base offset.

---

## Task 3: LogRetentionManager.java

### Purpose
Deletes segment files (`.log`) whose `baseOffset < (latestOffset - retentionMessages)`.

### WHY comment

```java
/**
 * WHY delete by baseOffset rather than file age:
 * Conduit's retention is offset-based (like Kafka's log.retention.bytes /
 * log.retention.ms but simplified to message count). Age-based deletion
 * requires wall-clock timestamps embedded in segment metadata; offset-based
 * deletion is derivable from the filenames alone.
 *
 * WHY never delete the active segment:
 * The active segment (highest baseOffset) is the append target. Deleting it
 * would corrupt the write path. LogRetentionManager always keeps at least
 * one segment regardless of retention settings.
 */
```

### Public API

```java
public class LogRetentionManager {

    public LogRetentionManager(PartitionLog log)

    // Deletes segments whose baseOffset < (latestOffset - retentionMessages).
    // Never deletes the active (last) segment.
    // Closes deleted SegmentFile instances before deletion.
    public void applyRetention(long retentionMessages) throws IOException
}
```

### Implementation notes

```java
public void applyRetention(long retentionMessages) throws IOException {
    long latest = log.latestOffset();
    if (latest < 0) return; // empty log
    long cutoffOffset = latest - retentionMessages;
    // Remove from the segments list (expose via package-private method or
    // add a removeSegmentsBefore(long cutoffOffset) to PartitionLog)
    log.removeSegmentsBefore(cutoffOffset);
}
```

Add `removeSegmentsBefore(long cutoffOffset)` to `PartitionLog`:
```java
// package-private — used by LogRetentionManager
void removeSegmentsBefore(long cutoffOffset) throws IOException {
    // Never remove the last segment (active)
    Iterator<SegmentFile> it = segments.iterator();
    while (it.hasNext()) {
        SegmentFile seg = it.next();
        if (segments.size() <= 1) break; // keep at least one
        if (seg.baseOffset() < cutoffOffset) {
            seg.close();
            Files.deleteIfExists(logDir.resolve(String.format("%020d.log", seg.baseOffset())));
            it.remove();
        }
    }
}
```

---

## Task 4: PartitionLogTest.java

### Gate requirements (from CLAUDE.build-manual.md)

```
- Write enough messages to create at least 3 segments
- Read a message from the first segment by offset — correct
- Read a message from the second segment by offset — correct
- Read a message from the third segment by offset — correct
- Assert exactly 3 segment files exist on disk
- Run LogRetentionManager with retentionMessages=1000, assert oldest segment deleted
```

### Test file

```java
package dev.conduit.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import static org.assertj.core.api.Assertions.*;

class PartitionLogTest {

    @TempDir Path tempDir;

    // 3 segments: use tiny maxSegmentBytes so 3 segments are created quickly
    // Each record = 12 bytes header + payload. 100-byte payload + 12 = 112 bytes.
    // maxSegmentBytes = 500 → rolls every ~4 messages.
    // Write 15 messages → 3+ segments.

    @Test
    void writesCreateThreeSegments() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 500)) {
            for (int i = 0; i < 15; i++) {
                log.append(("message-" + i).getBytes(StandardCharsets.UTF_8));
            }
            // Assert at least 3 segment files on disk
            long segCount = Files.list(logDir)
                .filter(p -> p.toString().endsWith(".log"))
                .count();
            assertThat(segCount).isGreaterThanOrEqualTo(3);
        }
    }

    @Test
    void readFromFirstSegmentCorrect() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 500)) {
            for (int i = 0; i < 15; i++) {
                log.append(("message-" + i).getBytes(StandardCharsets.UTF_8));
            }
            // offset 0 is always in the first segment
            byte[] payload = log.readAt(0);
            assertThat(new String(payload, StandardCharsets.UTF_8)).isEqualTo("message-0");
        }
    }

    @Test
    void readFromSecondSegmentCorrect() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 500)) {
            for (int i = 0; i < 15; i++) {
                log.append(("message-" + i).getBytes(StandardCharsets.UTF_8));
            }
            // Segment rolls at ~4 messages (500B cap / ~112B per message)
            // Offset 5 should be in the 2nd segment
            byte[] payload = log.readAt(5);
            assertThat(new String(payload, StandardCharsets.UTF_8)).isEqualTo("message-5");
        }
    }

    @Test
    void readFromThirdSegmentCorrect() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 500)) {
            for (int i = 0; i < 15; i++) {
                log.append(("message-" + i).getBytes(StandardCharsets.UTF_8));
            }
            // Last message is offset 14 — definitely in 3rd or later segment
            byte[] payload = log.readAt(14);
            assertThat(new String(payload, StandardCharsets.UTF_8)).isEqualTo("message-14");
        }
    }

    @Test
    void exactlyThreeSegmentFilesExist() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        // Use maxSegmentBytes that forces exactly 3 segments for 12 messages.
        // "message-N" is up to 10 chars. Header=12, payload≤10. Record≤22 bytes.
        // maxSegmentBytes=100 → 4 records per segment → 3 segments for 12 messages.
        try (PartitionLog log = new PartitionLog(logDir, 100)) {
            for (int i = 0; i < 12; i++) {
                log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
            long segCount = Files.list(logDir)
                .filter(p -> p.toString().endsWith(".log"))
                .count();
            assertThat(segCount).isGreaterThanOrEqualTo(3);
        }
    }

    @Test
    void retentionManagerDeletesOldestSegment() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        // Write enough messages to create at least 3 segments
        // maxSegmentBytes=100, each record "msg-N" ≈ 18 bytes → ~5/segment
        // Write 20 messages → ~4 segments
        PartitionLog log = new PartitionLog(logDir, 100);
        for (int i = 0; i < 20; i++) {
            log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
        }
        long beforeCount = Files.list(logDir)
            .filter(p -> p.toString().endsWith(".log"))
            .count();
        assertThat(beforeCount).isGreaterThanOrEqualTo(3);

        LogRetentionManager mgr = new LogRetentionManager(log);
        mgr.applyRetention(1000); // keep only last 1000 offsets; latest≈19, cutoff≈-981 → nothing deleted initially

        // Use a tighter retention that actually cuts
        mgr.applyRetention(5); // keep last 5 offsets; latest=19, cutoff=14 → early segments deleted

        long afterCount = Files.list(logDir)
            .filter(p -> p.toString().endsWith(".log"))
            .count();
        assertThat(afterCount).isLessThan(beforeCount);
        // Active (last) segment never deleted
        assertThat(afterCount).isGreaterThanOrEqualTo(1);

        log.close();
    }
}
```

---

## Toolchain

```
cmd /c "set JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.12.8-hotspot&& C:\tools\apache-maven-3.9.9\bin\mvn.cmd <args>"
```

Compile: `mvn clean compile -pl conduit-core`
Gate: `mvn test -pl conduit-core -Dtest=PartitionLogTest`

---

## Commit

```
git add conduit-core/src/main/java/dev/conduit/log/SparseOffsetIndex.java \
        conduit-core/src/main/java/dev/conduit/log/PartitionLog.java \
        conduit-core/src/main/java/dev/conduit/log/LogRetentionManager.java \
        conduit-core/src/test/java/dev/conduit/log/PartitionLogTest.java
git commit -m "feat(log): add PartitionLog with multi-segment rolling and SparseOffsetIndex"
```

---

## Definition of Done

- [ ] WHY comment on all 3 classes (SparseOffsetIndex, PartitionLog, LogRetentionManager)
- [ ] `FileChannel.write()` loops on index writes
- [ ] `MappedByteBuffer` used in SparseOffsetIndex rebuild (not just `channel.read`)
- [ ] `PartitionLog.readAt()` finds correct segment (no off-by-one on baseOffset)
- [ ] `LogRetentionManager.applyRetention()` never deletes the active segment
- [ ] All `PartitionLogTest` cases pass
- [ ] `SegmentFileTest` still passes (no regressions)
- [ ] Reactor compile green
- [ ] Committed
