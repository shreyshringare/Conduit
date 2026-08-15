# Phase C2 — Segment File Storage

**Goal:** Append-only log segment backed by FileChannel + MappedByteBuffer.
**Gate:** `SegmentFileTest` — 10k writes, full readback, close+reopen persistence.
**Module:** `conduit-core`
**Commits base:** `c68bdc6` (.gitignore)

---

## Files

| # | File | Action |
|---|------|--------|
| 1 | `conduit-core/src/main/java/dev/conduit/log/SegmentFile.java` | Create |
| 2 | `conduit-core/src/test/java/dev/conduit/log/SegmentFileTest.java` | Create |

---

## Task 1: SegmentFile.java

### Spec

```
Package: dev.conduit.log

On-disk record format (from CLAUDE.build-manual.md):
  [8 bytes: offset          big-endian long, monotonically increasing]
  [4 bytes: payload_length  big-endian int]
  [N bytes: payload]

Segment file path: {logDir}/{topic}-{partition}/{baseOffset:020d}.log
```

### Required WHY comment (verbatim block):

```java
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
 * WHY in-memory offsetIndex (TreeMap<Long, Long>):
 * On-disk records are variable-length, so finding offset N by scanning from
 * byte 0 is O(n). A TreeMap<offset, bytePosition> maintained in memory makes
 * readAt() O(log n) and is rebuilt by scanning the MappedByteBuffer when a
 * SegmentFile is reopened on an existing file.
 */
```

### Public API

```java
public class SegmentFile implements Closeable {

    // Opens or creates the segment at `path`.
    // If the file already exists with content, rebuilds offsetIndex by scanning.
    public SegmentFile(Path path, long baseOffset, int maxSizeBytes) throws IOException

    // Appends [8B offset][4B length][payload] via FileChannel.write() loop.
    // Also inserts offset→bytePosition into offsetIndex.
    public void append(long offset, byte[] payload) throws IOException

    // Reads payload for the given offset using MappedByteBuffer.
    // Throws IllegalArgumentException if offset not in index.
    // Throws IOException if stored offset doesn't match (index corruption guard).
    public byte[] readAt(long offset) throws IOException

    // Returns true when channel.size() >= maxSizeBytes.
    public boolean isFull()

    // channel.force(false) — durability flush.
    public void flush() throws IOException

    // Accessor for the base offset (used by PartitionLog for segment selection).
    public long baseOffset()

    // Current file size in bytes (used by PartitionLog + tests).
    public long size() throws IOException

    @Override
    public void close() throws IOException  // closes FileChannel
}
```

### Implementation notes

**rebuildIndex() private method:**
- Called from constructor when `channel.size() > 0`
- Maps full file with `channel.map(READ_ONLY, 0, channel.size())`
- Sets `ByteOrder.BIG_ENDIAN` on the buffer
- Scans: `while (buf.remaining() >= 12)` → read long offset, int length, record `offsetIndex.put(offset, pos)`, skip payload bytes

**readAt() implementation:**
- Look up `bytePos = offsetIndex.get(offset)` — throw `IllegalArgumentException` if null
- Map region: `channel.map(READ_ONLY, bytePos, channel.size() - bytePos)`
- Read 8B offset, validate matches, read 4B length, read payload bytes
- Return payload

**append() implementation:**
```java
long bytePos = channel.size();
ByteBuffer buf = ByteBuffer.allocate(12 + payload.length);
buf.order(ByteOrder.BIG_ENDIAN);
buf.putLong(offset);
buf.putInt(payload.length);
buf.put(payload);
buf.flip();
while (buf.hasRemaining()) {          // CLAUDE.md: loop until drained
    channel.write(buf);
}
offsetIndex.put(offset, bytePos);
```

**Fields:**
```java
private final FileChannel channel;
private final long baseOffset;
private final int maxSizeBytes;
private final TreeMap<Long, Long> offsetIndex; // offset → byte position in file
```

**Imports needed:**
```java
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.TreeMap;
```

### Non-negotiables (from CLAUDE.md)

- NEVER `FileOutputStream`, NEVER `Files.write()`, NEVER `RandomAccessFile`
- ALWAYS loop `FileChannel.write()` until buffer has no remaining bytes
- MUST use `MappedByteBuffer` for reads (not `channel.read(buf, pos)` alone)
- WHY comment block required — verbatim as specified above

---

## Task 2: SegmentFileTest.java

### Spec

```
Package: dev.conduit.log
Imports: JUnit 5, AssertJ, java.nio.file.{Files, Path}
```

### Test cases (all must pass for gate)

```
1. write10kMessagesAndReadBack()
   - Create SegmentFile at temp dir, maxSizeBytes=64*1024*1024 (64MB)
   - baseOffset = 0
   - Append offsets 0..9999, payload = ("msg-" + offset).getBytes(UTF_8)
   - For each offset 0..9999: readAt(offset) → assert payload == ("msg-" + offset)

2. closeAndReopenPersistence()
   - Same 10k write as above, then close()
   - Open new SegmentFile(samePath, 0, 64MB)
   - readAt(0) → assert payload == "msg-0"
   - readAt(9999) → assert payload == "msg-9999"

3. isFullReturnsFalseWhenUnderCapacity()
   - maxSizeBytes = 1024 * 1024 (1MB)
   - Write 1 message
   - isFull() → false (1 record << 1MB)

4. isFullReturnsTrueWhenOverCapacity()
   - maxSizeBytes = 100 (bytes) — tiny cap
   - Write 1 message with 200-byte payload
   - isFull() → true

5. readAtUnknownOffsetThrowsIllegalArgument()
   - Create empty-ish segment, write offset 5
   - readAt(999) → assertThrows(IllegalArgumentException.class)

6. appendLoopsDrainsFully()
   - Write a message, flush(), close(), reopen
   - File exists on disk and has size > 0
   (verifies FileChannel.write loop didn't lose bytes)

7. write1MoreAfter80Percent()
   - maxSizeBytes = 1000
   - Write enough to get to ~80%+ capacity (isFull() may be true after)
   - Write one more message (append must NOT throw even if isFull() is true)
   - readAt of the last offset succeeds
   (SegmentFile never refuses writes; isFull is advisory for PartitionLog)
```

### Setup / teardown

```java
@TempDir Path tempDir;

// Each test creates its own file:
Path segPath = tempDir.resolve("00000000000000000000.log");
```

---

## Toolchain

All Maven commands must use the wrapper:
```
cmd /c "set JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.12.8-hotspot&& C:\tools\apache-maven-3.9.9\bin\mvn.cmd <args>"
```

Compile check: `mvn clean compile -pl conduit-core`
Gate run: `mvn test -pl conduit-core -Dtest=SegmentFileTest`

---

## Commit

After gate passes:
```
git add conduit-core/src/main/java/dev/conduit/log/SegmentFile.java
git add conduit-core/src/test/java/dev/conduit/log/SegmentFileTest.java
git commit -m "feat(log): add SegmentFile with FileChannel+MappedByteBuffer append-only log"
```

---

## Definition of Done

- [ ] `SegmentFile.java` compiles with no warnings
- [ ] WHY comment present and substantive (not vague)
- [ ] No `FileOutputStream`, `Files.write()`, `RandomAccessFile` anywhere in the file
- [ ] `FileChannel.write()` called in a `while (buf.hasRemaining())` loop
- [ ] `MappedByteBuffer` used on read path
- [ ] All 7 `SegmentFileTest` cases pass
- [ ] `mvn clean compile` green for full reactor
- [ ] Committed
