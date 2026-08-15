package dev.conduit.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import static org.assertj.core.api.Assertions.*;

class SegmentFileTest {

    @TempDir Path tempDir;

    // Test 1: write 10k messages, read back every one by offset
    @Test
    void write10kMessagesAndReadBack() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 64 * 1024 * 1024)) {
            for (int i = 0; i < 10_000; i++) {
                seg.append(i, ("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
            for (int i = 0; i < 10_000; i++) {
                byte[] payload = seg.readAt(i);
                assertThat(new String(payload, StandardCharsets.UTF_8)).isEqualTo("msg-" + i);
            }
        }
    }

    // Test 2: close and reopen — data must survive
    @Test
    void closeAndReopenPersistence() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        // Write
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 64 * 1024 * 1024)) {
            for (int i = 0; i < 10_000; i++) {
                seg.append(i, ("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
        }
        // Reopen — new instance, same path
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 64 * 1024 * 1024)) {
            assertThat(new String(seg.readAt(0), StandardCharsets.UTF_8)).isEqualTo("msg-0");
            assertThat(new String(seg.readAt(9999), StandardCharsets.UTF_8)).isEqualTo("msg-9999");
        }
    }

    // Test 3: isFull false when under capacity
    @Test
    void isFullReturnsFalseWhenUnderCapacity() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 1024 * 1024)) {
            seg.append(0, "hello".getBytes(StandardCharsets.UTF_8));
            assertThat(seg.isFull()).isFalse();
        }
    }

    // Test 4: isFull true when over tiny cap
    @Test
    void isFullReturnsTrueWhenOverCapacity() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 10)) {
            seg.append(0, new byte[200]);
            assertThat(seg.isFull()).isTrue();
        }
    }

    // Test 5: readAt unknown offset throws IllegalArgumentException
    @Test
    void readAtUnknownOffsetThrowsIllegalArgument() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 64 * 1024 * 1024)) {
            seg.append(5, "data".getBytes(StandardCharsets.UTF_8));
            assertThatThrownBy(() -> seg.readAt(999))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    // Test 6: append fully written to disk (flush + reopen)
    @Test
    void appendWrittenFullyToDisk() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 64 * 1024 * 1024)) {
            seg.append(0, "persisted".getBytes(StandardCharsets.UTF_8));
            seg.flush();
        }
        // Reopen and verify
        try (SegmentFile seg = new SegmentFile(segPath, 0L, 64 * 1024 * 1024)) {
            assertThat(seg.size()).isGreaterThan(0);
            assertThat(new String(seg.readAt(0), StandardCharsets.UTF_8)).isEqualTo("persisted");
        }
    }

    // Test 7: write 1 more message even after isFull — append must not throw
    @Test
    void write1MoreAfterCapacityExceeded() throws Exception {
        Path segPath = tempDir.resolve("00000000000000000000.log");
        int maxSize = 100;
        try (SegmentFile seg = new SegmentFile(segPath, 0L, maxSize)) {
            // Write enough to exceed capacity
            seg.append(0, new byte[200]);
            assertThat(seg.isFull()).isTrue();
            // Write one more — must not throw; isFull is advisory
            seg.append(1, "extra".getBytes(StandardCharsets.UTF_8));
            // Both offsets readable
            assertThat(seg.readAt(0)).hasSize(200);
            assertThat(new String(seg.readAt(1), StandardCharsets.UTF_8)).isEqualTo("extra");
        }
    }
}
