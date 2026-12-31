package com.castle.storage;

import com.castle.record.RecordBatch;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The offsets log: a real magic-2 record-batch log in
 * {@code <log.dirs>/__consumer_offsets-0/}, appended one fsynced batch per commit,
 * CRC-validated and torn-tail-truncated by the same {@link LogSegment} recovery walk
 * as a topic partition, and compacted to one record per key on demand.
 *
 * <p>Run with: {@code mvn -q -Dtest=OffsetsLogTest test}
 */
class OffsetsLogTest {

    @TempDir
    Path tmp;

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private Path logFile(OffsetsLog log) {
        return log.dir().resolve("00000000000000000000.log");
    }

    @Test
    @DisplayName("append + replay round-trips key and value bytes in log order")
    void appendAndReplay() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k2"), utf8("v2"));
            log.append(utf8("k1"), utf8("v1b"));
            List<OffsetsLog.Entry> entries = log.replay();
            assertEquals(3, entries.size());
            assertArrayEquals(utf8("k1"), entries.get(0).key());
            assertArrayEquals(utf8("v1"), entries.get(0).value());
            assertArrayEquals(utf8("k2"), entries.get(1).key());
            assertArrayEquals(utf8("v1b"), entries.get(2).value());
            assertEquals(3, log.recordCount());
            assertEquals(3, log.batchCount());
            assertEquals(tmp.resolve("__consumer_offsets-0"), log.dir());
        }
    }

    @Test
    @DisplayName("the file on disk is a sequence of CRC-valid magic-2 record batches")
    void fileHoldsRealRecordBatches() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("a"), utf8("1"));
            log.append(utf8("b"), utf8("2"));
            byte[] bytes = Files.readAllBytes(logFile(log));
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            int batches = 0;
            while (buffer.hasRemaining()) {
                RecordBatch batch = RecordBatch.parse(buffer);
                assertTrue(batch.verifyCrc());
                assertEquals(1, batch.recordCount());
                batches++;
            }
            assertEquals(2, batches);
        }
    }

    @Test
    @DisplayName("reopening keeps entries and the next append continues the offset sequence")
    void reopenContinues() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k2"), utf8("v2"));
        }
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            assertEquals(2, log.replay().size());
            log.append(utf8("k3"), utf8("v3"));
            List<OffsetsLog.Entry> entries = log.replay();
            assertEquals(3, entries.size());
            assertEquals(3, log.recordCount());
            assertArrayEquals(utf8("k3"), entries.get(2).key());
        }
    }

    @Test
    @DisplayName("compact() keeps the last value per key and rewrites the log to one batch")
    void compactionKeepsLastValuePerKey() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k1"), utf8("v2"));
            log.append(utf8("k2"), utf8("v3"));
            log.append(utf8("k1"), utf8("v4"));
            long before = log.byteSize();
            assertEquals(4, log.recordCount());

            int kept = log.compact();
            assertEquals(2, kept);
            List<OffsetsLog.Entry> entries = log.replay();
            assertEquals(2, entries.size());
            assertArrayEquals(utf8("k1"), entries.get(0).key());
            assertArrayEquals(utf8("v4"), entries.get(0).value());
            assertArrayEquals(utf8("k2"), entries.get(1).key());
            assertArrayEquals(utf8("v3"), entries.get(1).value());
            assertEquals(1, log.batchCount());
            assertEquals(2, log.recordCount());
            assertTrue(log.byteSize() < before);
            // the compaction temp dir is gone
            assertTrue(Files.notExists(log.dir().resolve("compaction")));
        }
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            assertEquals(2, log.replay().size());
        }
    }

    @Test
    @DisplayName("a failed compaction rename reopens the old log, removes the temp dir, and the failure surfaces")
    void failedCompactionRenameCleansUpAndKeepsTheOldLog() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp, (source, target) -> {
            throw new IOException("simulated crash before the rename");
        })) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k1"), utf8("v2"));
            log.append(utf8("k2"), utf8("v3"));

            IOException failure = assertThrows(IOException.class, log::compact);
            assertEquals("simulated crash before the rename", failure.getMessage());
            assertEquals(3, log.replay().size(), "the old log is intact — nothing was renamed over it");
            assertEquals(3, log.recordCount(), "the instance reopened the old log and keeps working");
            assertTrue(Files.notExists(log.dir().resolve("compaction")), "the temp dir is removed on failure");

            log.append(utf8("k3"), utf8("v4"));
            assertEquals(4, log.replay().size(), "appends continue on the reopened old log");
        }
        try (OffsetsLog reopened = OffsetsLog.open(tmp)) {
            assertEquals(4, reopened.replay().size(), "a fresh open still sees the old log's four entries");
            assertEquals(3, reopened.compact(), "a healthy compaction after the failed one succeeds");
            assertEquals(3, reopened.replay().size());
            assertTrue(Files.notExists(reopened.dir().resolve("compaction")));
        }
    }

    @Test
    @DisplayName("a leftover compaction dir from a crash before the rename is ignored on open and deleted by compact()")
    void leftoverTempDirFromCrashBeforeRenameIsCleanedUp() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k1"), utf8("v2"));
        }
        // The crash state: the compacted segment was half-built in the temp dir and the
        // process died before the atomic rename. The live log was never replaced.
        Path stale = tmp.resolve("__consumer_offsets-0").resolve("compaction");
        Files.createDirectories(stale);
        Files.writeString(stale.resolve("00000000000000000000.log"), "half-built compacted segment");
        Files.writeString(stale.resolve("00000000000000000000.index"), "stale index");

        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            assertEquals(2, log.replay().size(), "the live log is the truth; the temp dir is ignored");
            assertEquals(1, log.compact());
            assertEquals(1, log.replay().size());
            assertEquals(1, log.batchCount());
            assertTrue(Files.notExists(stale), "the leftover temp dir is deleted before rebuilding");
        }
        try (OffsetsLog reopened = OffsetsLog.open(tmp)) {
            List<OffsetsLog.Entry> entries = reopened.replay();
            assertEquals(1, entries.size());
            assertArrayEquals(utf8("v2"), entries.get(0).value(), "the last value per key survived");
        }
    }

    @Test
    @DisplayName("compact() leaves a log that already has one record per key untouched")
    void compactIsNoOpWhenUnique() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k2"), utf8("v2"));
            long before = log.byteSize();
            assertEquals(2, log.compact());
            assertEquals(before, log.byteSize());
            assertEquals(2, log.batchCount());
        }
    }

    @Test
    @DisplayName("a torn trailing append is truncated on open — the complete prefix survives")
    void tornTailIsTruncated() throws IOException {
        long completeSize;
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k2"), utf8("v2"));
            completeSize = Files.size(logFile(log));
        }
        Path file = tmp.resolve("__consumer_offsets-0").resolve("00000000000000000000.log");
        Files.write(file, new byte[] {0, 0, 0, 0, 0, 1, 2, 3}, StandardOpenOption.APPEND);
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            List<OffsetsLog.Entry> entries = log.replay();
            assertEquals(2, entries.size());
            assertArrayEquals(utf8("k2"), entries.get(1).key());
            assertEquals(completeSize, Files.size(file));
        }
    }

    @Test
    @DisplayName("a CRC-invalid trailing batch is truncated at the last valid batch")
    void corruptTailIsTruncated() throws IOException {
        long firstBatchSize;
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            log.append(utf8("k1"), utf8("v1"));
            log.append(utf8("k2"), utf8("v2"));
            byte[] bytes = Files.readAllBytes(logFile(log));
            firstBatchSize = RecordBatch.parse(ByteBuffer.wrap(bytes)).size();
            int corruptAt = (int) firstBatchSize + 30;      // inside the second batch's CRC scope
            bytes[corruptAt] ^= 0x01;
            Files.write(logFile(log), bytes);
        }
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            List<OffsetsLog.Entry> entries = log.replay();
            assertEquals(1, entries.size());
            assertArrayEquals(utf8("k1"), entries.get(0).key());
            assertEquals(firstBatchSize, Files.size(logFile(log)));
        }
    }

    @Test
    @DisplayName("a null key is refused — a compacted log is keyed by definition")
    void nullKeyRefused() throws IOException {
        try (OffsetsLog log = OffsetsLog.open(tmp)) {
            assertThrows(IllegalArgumentException.class, () -> log.append(null, utf8("v")));
        }
    }
}
