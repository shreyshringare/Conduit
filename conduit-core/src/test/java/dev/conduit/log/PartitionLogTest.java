package dev.conduit.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.*;

class PartitionLogTest {

    @TempDir Path tempDir;

    @Test
    void writesCreateMultipleSegments() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        // maxSegmentBytes=100: "msg-N" payload=5-6 bytes, record=17-18 bytes
        // ~5-6 records per segment → 15 records → at least 3 segments
        try (PartitionLog log = new PartitionLog(logDir, 100)) {
            for (int i = 0; i < 15; i++) {
                log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
            long segCount = Files.list(logDir)
                .filter(p -> p.toString().endsWith(".log"))
                .count();
            assertThat(segCount).isGreaterThanOrEqualTo(3);
        }
    }

    @Test
    void readFromFirstSegmentCorrect() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 100)) {
            for (int i = 0; i < 15; i++) {
                log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
            assertThat(new String(log.readAt(0), StandardCharsets.UTF_8)).isEqualTo("msg-0");
        }
    }

    @Test
    void readFromSecondSegmentCorrect() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 100)) {
            for (int i = 0; i < 15; i++) {
                log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
            // Segment rolls after ~6 records (85 bytes → 102 bytes at offset 5, roll at 6).
            // Offset 7 is guaranteed to land in the second segment.
            assertThat(new String(log.readAt(7), StandardCharsets.UTF_8)).isEqualTo("msg-7");
        }
    }

    @Test
    void readFromThirdSegmentCorrect() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 100)) {
            for (int i = 0; i < 15; i++) {
                log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
            }
            assertThat(new String(log.readAt(14), StandardCharsets.UTF_8)).isEqualTo("msg-14");
        }
    }

    @Test
    void exactlyThreeOrMoreSegmentFilesExist() throws Exception {
        Path logDir = tempDir.resolve("test-topic-0");
        try (PartitionLog log = new PartitionLog(logDir, 100)) {
            for (int i = 0; i < 20; i++) {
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
        PartitionLog log = new PartitionLog(logDir, 100);
        for (int i = 0; i < 20; i++) {
            log.append(("msg-" + i).getBytes(StandardCharsets.UTF_8));
        }

        long beforeCount = Files.list(logDir)
            .filter(p -> p.toString().endsWith(".log"))
            .count();
        assertThat(beforeCount).isGreaterThanOrEqualTo(3);

        LogRetentionManager mgr = new LogRetentionManager(log);
        // retentionMessages=5: latest=19, cutoff=14 → segments with baseOffset<14 deleted
        mgr.applyRetention(5);

        long afterCount = Files.list(logDir)
            .filter(p -> p.toString().endsWith(".log"))
            .count();
        assertThat(afterCount).isLessThan(beforeCount);
        assertThat(afterCount).isGreaterThanOrEqualTo(1); // active segment preserved

        log.close();
    }
}
