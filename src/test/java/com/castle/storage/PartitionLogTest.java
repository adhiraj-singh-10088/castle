package com.castle.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.castle.record.DefaultRecord;
import com.castle.record.RecordBatch;
import com.castle.record.TestBatches;

/**
 * Row Sun 27: fsync policy (per batch by default, forced inside LogSegment.append),
 * position tracking, segment rolling by size, and the crash test — a separate JVM is
 * SIGKILLed mid-append and recovery must show no corruption and no phantom records.
 */
class PartitionLogTest {

    private static final long BASE_TIMESTAMP = 1_798_000_000_000L;
    /** Small enough that 30 single-record batches must roll more than once. */
    private static final long TEST_SEGMENT_BYTES = 300;

    @TempDir
    Path root;

    private Path partitionDir() {
        return root.resolve("castle-test-0");
    }

    @Test
    void rollsBySizeAndKeepsOffsetsConsecutiveAcrossSegments() throws IOException {
        try (PartitionLog log = PartitionLog.create(partitionDir(), TEST_SEGMENT_BYTES, 1)) {
            for (int i = 0; i < 30; i++) {
                assertEquals(i, log.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i)));
            }
            assertTrue(log.segmentCount() > 1, "300-byte limit must have forced a roll");
            assertEquals(30, log.nextOffset());

            // Reads across segment boundaries land in the right segment.
            for (int offset : new int[] {0, 7, 14, 15, 22, 29}) {
                RecordBatch batch = log.read(offset);
                assertTrue(batch.baseOffset() <= offset && batch.lastOffset() >= offset);
            }
        }
        try (PartitionLog reopened = PartitionLog.open(partitionDir(), TEST_SEGMENT_BYTES, 1)) {
            assertEquals(30, reopened.nextOffset(), "all segments replay on open");
            assertEquals("value-22", reopened.read(22).records().get(0).valueAsString());
        }
    }

    @Test
    void tornTrailingBatchIsTruncatedOnRecovery() throws IOException {
        // One segment holds everything: the torn tail must land in the last segment.
        Path partition = partitionDir();
        try (PartitionLog log = PartitionLog.create(partition, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            for (int i = 0; i < 10; i++) {
                log.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
        }
        // (recovery assertions below double-check the offset state)

        // A kill -9 mid-write leaves a batch on disk only as a 40-byte prefix.
        byte[] victim = TestBatches.batch(0, BASE_TIMESTAMP, "never-acknowledged");
        Path logFile = partition.resolve(LogSegment.fileName(0, ".log"));
        try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(victim, 0, 40), Files.size(logFile));
        }
        long tornFileSize = Files.size(logFile);

        try (PartitionLog recovered = PartitionLog.open(partition, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            assertEquals(10, recovered.nextOffset(),
                    "the partial batch was never acknowledged — it must not exist after recovery");
            assertTrue(Files.size(logFile) < tornFileSize,
                    "recovery must truncate the torn prefix off the file");
            long assigned = recovered.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-10"));
            assertEquals(10, assigned, "appends continue from the recovered end");
            assertEquals("value-10", recovered.read(10).records().get(0).valueAsString());
        }
    }

    @Test
    void kill9MidAppendRecoversWithoutPhantomRecords() throws Exception {
        Path dir = partitionDir();
        Path output = root.resolve("crash-writer.out");
        Process child = new ProcessBuilder(resolveJava(),
                "-cp", System.getProperty("java.class.path"),
                "com.castle.storage.CrashWriter", dir.toString())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.to(output.toFile()))
                .start();

        // Wait until at least ~20 batches are on disk, so the kill lands mid-append stream.
        Path logFile = dir.resolve(LogSegment.fileName(0, ".log"));
        assertTrue(waitForFileBytes(logFile, 1500, Duration.ofSeconds(20)),
                "crash writer never made progress: " + Files.readString(output));

        child.destroyForcibly(); // SIGKILL — the process equivalent of a power cut
        assertTrue(child.waitFor(20, TimeUnit.SECONDS), "child did not die");
        assertTrue(child.exitValue() != 0, "a SIGKILLed process must not exit cleanly");

        try (PartitionLog recovered = PartitionLog.open(dir, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            long end = recovered.nextOffset();
            assertTrue(end >= 20, "recovery saw " + end + " batches; expected real progress");
            // No phantom records: every offset up to the recovered end decodes, in
            // order, with the value the crash writer wrote for that offset.
            for (long offset = 0; offset < end; offset++) {
                RecordBatch batch = recovered.read(offset);
                DefaultRecord record = batch.records().get((int) (offset - batch.baseOffset()));
                assertEquals("crash-" + offset, new String(record.value(), UTF_8),
                        "offset " + offset + " after crash");
            }
            // The broker keeps going from the recovered end — no gap, no reuse.
            long assigned = recovered.append(TestBatches.batch(0, BASE_TIMESTAMP, "after-crash"));
            assertEquals(end, assigned);
            assertEquals("after-crash", recovered.read(end).records().get(0).valueAsString());
        }
    }

    @Test
    void aTruncatedNonLastSegmentFailsTheOpenLoudly() throws IOException {
        try (PartitionLog log = PartitionLog.create(partitionDir(), TEST_SEGMENT_BYTES, 1)) {
            for (int i = 0; i < 30; i++) {
                log.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
        }
        // Chop 10 bytes off the FIRST segment. It was rolled while complete, so
        // damage there is not a crash-mid-write torn tail — it must fail the open
        // instead of silently punching a hole in the offset space.
        Path firstSegment = partitionDir().resolve(LogSegment.fileName(0, ".log"));
        try (FileChannel channel = FileChannel.open(firstSegment, StandardOpenOption.WRITE)) {
            channel.truncate(Files.size(firstSegment) - 10);
        }
        assertThrows(IOException.class, () -> PartitionLog.open(partitionDir(), TEST_SEGMENT_BYTES, 1),
                "a non-last segment with a truncated batch must fail the open loudly");
    }

    private static String resolveJava() {
        Path javaHome = Path.of(System.getProperty("java.home"));
        Path java = javaHome.resolve("bin").resolve("java");
        assertTrue(Files.exists(java), "no java launcher at " + java);
        return java.toString();
    }

    private static boolean waitForFileBytes(Path file, long bytes, Duration timeout) throws IOException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.exists(file) && Files.size(file) >= bytes) {
                return true;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }
}
