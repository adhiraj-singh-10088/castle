package com.castle.storage;

import com.castle.record.RecordBatch;
import com.castle.record.TestBatches;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The zero-copy fetch source: {@link PartitionLog#readRange} returns complete batches
 * as file slices — the batch containing the fetch offset is included whole, extra
 * batches stop at maxBytes (first batch always included), the high watermark caps the
 * range, and a fetch that crosses a segment boundary yields one slice per segment.
 *
 * <p>Run with: {@code mvn -q -Dtest=LogRangeTest test}
 */
class LogRangeTest {

    private static final long TS = 1_780_000_000_000L;

    @TempDir
    Path root;

    private Path dir() {
        return root.resolve("demo-0");
    }

    /** Reads all bytes a range's slices point at, in slice order. */
    private static byte[] materialize(LogRange range) throws IOException {
        byte[] out = new byte[(int) range.byteCount()];
        int at = 0;
        for (LogRange.Slice slice : range.slices()) {
            ByteBuffer buffer = ByteBuffer.wrap(out, at, (int) slice.length());
            long position = slice.position();
            while (buffer.hasRemaining()) {
                int read = slice.channel().read(buffer, position);
                if (read < 0) {
                    throw new IOException("slice ended early");
                }
                position += read;
            }
            at += (int) slice.length();
        }
        return out;
    }

    /** Base offsets of the batches contained in a range's bytes. */
    private static List<Long> baseOffsets(byte[] bytes) throws IOException {
        List<Long> offsets = new ArrayList<>();
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        while (buffer.hasRemaining()) {
            RecordBatch batch = RecordBatch.parse(buffer);
            offsets.add(batch.baseOffset());
        }
        return offsets;
    }

    private static byte[] concat(byte[]... parts) {
        int total = Arrays.stream(parts).mapToInt(p -> p.length).sum();
        byte[] out = new byte[total];
        int at = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, out, at, part.length);
            at += part.length;
        }
        return out;
    }

    @Test
    @DisplayName("range from offset 1 starts at the batch containing 1 and includes later batches")
    void rangeFromMiddleOffset() throws IOException {
        try (PartitionLog log = PartitionLog.create(dir(), PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            byte[] b0 = TestBatches.batch(0, TS, "a");
            byte[] b1 = TestBatches.batch(0, TS, "b");
            byte[] b2 = TestBatches.batch(0, TS, "c");
            log.append(b0);
            log.append(b1);
            log.append(b2);

            LogRange range = log.readRange(1, 10_000, 3);
            assertEquals(b1.length + b2.length, range.byteCount());
            assertEquals(1, range.slices().size(), "contiguous batches coalesce into one slice");
            assertTrue(Arrays.equals(concat(b1, b2), materialize(range)));
            assertEquals(List.of(1L, 2L), baseOffsets(materialize(range)));
        }
    }

    @Test
    @DisplayName("maxBytes caps extra batches; the first batch is returned even when it exceeds the cap")
    void maxBytesAlwaysKeepsTheFirstBatch() throws IOException {
        try (PartitionLog log = PartitionLog.create(dir(), PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            byte[] b0 = TestBatches.batch(0, TS, "a", "b");
            byte[] b1 = TestBatches.batch(0, TS, "c", "d");
            log.append(b0);
            log.append(b1);

            LogRange capped = log.readRange(0, 1, 4);
            assertEquals(b0.length, capped.byteCount(), "cap of 1 byte still returns the first batch");
            assertTrue(Arrays.equals(b0, materialize(capped)));
            assertEquals(List.of(0L), baseOffsets(materialize(capped)));

            LogRange full = log.readRange(0, 10_000, 4);
            assertEquals(b0.length + b1.length, full.byteCount());
            assertTrue(Arrays.equals(concat(b0, b1), materialize(full)));
        }
    }

    @Test
    @DisplayName("the high watermark caps the range: batches at or past it are not exposed")
    void highWatermarkCapsTheRange() throws IOException {
        try (PartitionLog log = PartitionLog.create(dir(), PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            byte[] b0 = TestBatches.batch(0, TS, "a");
            byte[] b1 = TestBatches.batch(0, TS, "b");
            byte[] b2 = TestBatches.batch(0, TS, "c");
            log.append(b0);
            log.append(b1);
            log.append(b2);

            LogRange range = log.readRange(0, 10_000, 1);
            assertEquals(b0.length, range.byteCount());
            assertEquals(List.of(0L), baseOffsets(materialize(range)));
        }
    }

    @Test
    @DisplayName("a range crossing a segment boundary yields one slice per segment, in order")
    void crossSegmentRangeYieldsPerSegmentSlices() throws IOException {
        // Each one-record batch is ~75 bytes; a 100-byte limit forces a roll after two.
        try (PartitionLog log = PartitionLog.create(dir(), 100, 1)) {
            for (int i = 0; i < 4; i++) {
                log.append(TestBatches.batch(0, TS, "value-" + i));
            }
            assertTrue(log.segmentCount() > 1, "the small limit must have rolled segments");

            LogRange range = log.readRange(0, 10_000, 4);
            assertEquals(log.segmentCount(), range.slices().size(), "one slice per segment crossed");
            assertEquals(List.of(0L, 1L, 2L, 3L), baseOffsets(materialize(range)));
        }
    }

    @Test
    @DisplayName("an offset at the high watermark is an empty range; one past it is an error")
    void offsetAtAndPastTheWatermark() throws IOException {
        try (PartitionLog log = PartitionLog.create(dir(), PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            log.append(TestBatches.batch(0, TS, "a", "b"));
            LogRange empty = log.readRange(2, 10_000, 2);
            assertEquals(0, empty.byteCount());
            assertTrue(empty.slices().isEmpty());
            assertThrows(IOException.class, () -> log.readRange(3, 10_000, 2));
        }
    }
}
