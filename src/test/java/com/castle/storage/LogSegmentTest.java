package com.castle.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.castle.record.DefaultRecord;
import com.castle.record.RecordBatch;
import com.castle.record.TestBatches;

/**
 * Row Sat 26: LogSegment append + base-offset assignment, sparse offset index + binary
 * search, and index rebuild. The "right record" check decodes the fetched batch in the
 * test — the storage layer itself only ever reads headers.
 */
class LogSegmentTest {

    private static final long BASE_TIMESTAMP = 1_798_000_000_000L;

    @TempDir
    Path dir;

    @Test
    void aThousandAppendsGetConsecutiveOffsets() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            long first = -1;
            long previous = -1;
            for (int i = 0; i < 1000; i++) {
                long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
                if (first < 0) {
                    first = assigned;
                } else {
                    assertEquals(previous + 1, assigned, "offsets must be consecutive");
                }
                previous = assigned;
            }
            assertEquals(0, first);
            assertEquals(999, segment.lastOffset());
            assertEquals(1000, segment.nextOffset());
        }
    }

    @Test
    void randomFetchAtOffset734ReturnsTheRightRecord() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 1000; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }

            assertRightRecord(segment, 734); // the row's named case

            // And a seeded sweep across the whole range, so the test is not one lucky hit.
            Random random = new Random(0x5EED);
            List<Integer> offsets = new ArrayList<>(List.of(0, 1, 999));
            for (int i = 0; i < 50; i++) {
                offsets.add(random.nextInt(1000));
            }
            for (int offset : offsets) {
                assertRightRecord(segment, offset);
            }
        }
    }

    private static void assertRightRecord(LogSegment segment, long offset) throws IOException {
        RecordBatch batch = segment.read(offset);
        DefaultRecord match = null;
        for (DefaultRecord record : batch.records()) {
            if (record.offset() == offset) {
                match = record;
            }
        }
        assertTrue(match != null, "offset " + offset + " must be inside the fetched batch");
        assertEquals("value-" + offset, match.valueAsString());
        assertEquals(BASE_TIMESTAMP + (offset - batch.baseOffset()), match.timestamp());
    }

    @Test
    void theIndexIsSparse() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 1000; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
            // ~80 bytes per batch -> ~80 KB of log -> one entry per 4 KB means far
            // fewer entries than batches, yet lookups still land on the right record
            // (scanning forward from the entry is part of the fetch path).
            int entries = segment.indexEntries();
            assertTrue(entries < 1000 / 4, "sparse index, got " + entries + " entries for 1000 batches");
            assertRightRecord(segment, 734);
        }
    }

    @Test
    void deletedIndexIsRebuiltFromALogScan() throws IOException {
        long assigned734 = -1;
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 1000; i++) {
                long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
                if (i == 734) {
                    assigned734 = assigned;
                }
            }
        }
        assertEquals(734, assigned734);

        // The index is derived state: delete it, and the open itself rebuilds it
        // from the log alone (rebuildIndex() is also callable explicitly).
        Path indexFile = dir.resolve(LogSegment.fileName(0, ".index"));
        Files.delete(indexFile);
        try (LogSegment segment = LogSegment.open(dir, 0)) {
            assertEquals(1000, segment.nextOffset(), "log end offset survives without the index");
            assertTrue(segment.indexEntries() > 0, "open must rebuild a deleted index");
            long rebuilt = segment.rebuildIndex();
            assertEquals(rebuilt, segment.indexEntries());
            assertRightRecord(segment, 734);
            assertRightRecord(segment, 0);
            assertRightRecord(segment, 999);
        }
    }

    @Test
    void reopeningARestoredSegmentContinuesTheOffsetSequence() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 50; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
        }
        try (LogSegment segment = LogSegment.open(dir, 0)) {
            assertEquals(50, segment.nextOffset());
            long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-50"));
            assertEquals(50, assigned);
            assertEquals(51, segment.nextOffset());
            assertRightRecord(segment, 50);
        }
    }

    @Test
    void aCorruptBatchIsRejectedWithoutTouchingTheDisk() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-0"));

            byte[] corrupt = TestBatches.batch(0, BASE_TIMESTAMP, "bad");
            corrupt[40] ^= 0x01; // a byte inside the CRC scope
            assertThrows(IOException.class, () -> segment.append(corrupt));

            assertEquals(1, segment.nextOffset(), "the rejected append must not consume an offset");
            assertRightRecord(segment, 0);
        }
    }

    @Test
    void aCorruptIndexIsDeletedAndRebuiltNotAFailedOpen() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 50; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
        }
        // A non-monotonic index (stale torn/garbage write): open must discard the
        // derived file and rebuild it from the log — never fail the open over it.
        Path indexFile = dir.resolve(LogSegment.fileName(0, ".index"));
        try (FileChannel channel = FileChannel.open(indexFile, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            channel.write(ByteBuffer.allocate(16)
                    .putInt(7).putInt(4096) // entry 0
                    .putInt(3).putInt(80)   // entry 1 — behind entry 0: not monotonic
                    .flip());
        }
        try (LogSegment segment = LogSegment.open(dir, 0)) {
            assertEquals(50, segment.nextOffset(), "log end offset comes from the log, not the index");
            assertTrue(segment.indexEntries() > 0, "the discarded index must be rebuilt on open");
            assertRightRecord(segment, 10);
            assertRightRecord(segment, 49);
        }
    }

    @Test
    void aStaleIndexEntryCannotRewindTheLogEnd() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 100; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
        }
        // A stale but *monotonic* last entry — position far past the log. The index is
        // derived state: open must validate it against the log, never rewind LEO to it.
        Path indexFile = dir.resolve(LogSegment.fileName(0, ".index"));
        try (FileChannel channel = FileChannel.open(indexFile, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            channel.write(ByteBuffer.allocate(8).putInt(99).putInt(999_999).flip());
        }
        try (LogSegment segment = LogSegment.open(dir, 0)) {
            assertEquals(100, segment.nextOffset(), "a stale index must not rewind the log end");
            assertRightRecord(segment, 50);
            long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-100"));
            assertEquals(100, assigned, "no offset may be reused after recovery");
        }
    }

    @Test
    void anAppendTakesExactlyOneBatch() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            byte[] first = TestBatches.batch(0, BASE_TIMESTAMP, "one");
            byte[] second = TestBatches.batch(0, BASE_TIMESTAMP, "two");
            byte[] both = new byte[first.length + second.length];
            System.arraycopy(first, 0, both, 0, first.length);
            System.arraycopy(second, 0, both, first.length, second.length);
            assertThrows(IOException.class, () -> segment.append(both),
                    "two concatenated batches must be rejected, not partially written");
            assertEquals(0, segment.nextOffset(), "the rejected append must not consume offsets");
            assertEquals(0, segment.sizeInBytes(), "nothing may be written");

            byte[] padded = Arrays.copyOf(first, first.length + 5); // trailing bytes
            assertThrows(IOException.class, () -> segment.append(padded),
                    "trailing bytes after one batch must be rejected too");
            assertEquals(0, segment.nextOffset());
            assertEquals(0, segment.sizeInBytes());
        }
    }

    @Test
    void nextOffsetFollowsLastOffsetDeltaNotRecordCount() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            // CRC-valid header claiming 3 records whose body holds exactly one
            // (lastOffsetDelta 0). The batch's last offset is 0, so the next append
            // gets 1 — offsets 1..2 were never in this batch and must not be skipped.
            long assigned = segment.append(TestBatches.batchWithRecordCount(0, BASE_TIMESTAMP, 3, "only"));
            assertEquals(0, assigned);
            assertEquals(1, segment.nextOffset(), "nextOffset advances by lastOffsetDelta + 1");
            assertEquals(0, segment.lastOffset());
            long next = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "after"));
            assertEquals(1, next, "no offset may be skipped to the recordCount");
            assertEquals("after", segment.read(1).records().get(0).valueAsString());
        }
    }

    @Test
    void aCompleteLengthBatchWithATornBodyIsTruncatedNotTrusted() throws IOException {
        buildTenBatches();
        long intactSize = Files.size(dir.resolve(LogSegment.fileName(0, ".log")));
        // Broker-shaped torn tail: a complete-length batch whose baseOffset was
        // already patched to 10, but whose body never flushed — 4 zeroed body bytes
        // break the CRC while every length check still passes. Length-only recovery
        // would accept it and set nextOffset to 11.
        byte[] torn = TestBatches.batch(10, BASE_TIMESTAMP, "torn");
        for (int i = RecordBatch.HEADER_SIZE; i < RecordBatch.HEADER_SIZE + 4; i++) {
            torn[i] = 0;
        }
        writeRawAtEnd(torn);

        // A segment rolled while complete fails the open loudly on such damage...
        assertThrows(IOException.class, () -> LogSegment.open(dir, 0, false, LogSegment.FLUSH_EVERY_BATCH));
        // ...and startup recovery truncates it — the log ends at the last complete batch.
        try (LogSegment segment = LogSegment.open(dir, 0)) {
            assertEquals(10, segment.nextOffset(), "a CRC-invalid trailing batch must not extend the log end");
            assertEquals(intactSize, Files.size(dir.resolve(LogSegment.fileName(0, ".log"))),
                    "recovery must truncate the torn batch off the file");
            assertThrows(IOException.class, () -> segment.read(10),
                    "offset 10 was torn — it must not be readable");
            long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-10"));
            assertEquals(10, assigned, "no offset may be reused after recovery");
        }
    }

    @Test
    void aTrailingBatchWithARewoundBaseOffsetCannotRewindTheLogEnd() throws IOException {
        buildTenBatches();
        long intactSize = Files.size(dir.resolve(LogSegment.fileName(0, ".log")));
        // CRC-valid but from another life: baseOffset 0 on a log that ends at 9.
        // Trusting it rewinds nextOffset to 1 and the next append reuses offset 1.
        writeRawAtEnd(TestBatches.batch(0, BASE_TIMESTAMP, "phantom"));

        assertThrows(IOException.class, () -> LogSegment.open(dir, 0, false, LogSegment.FLUSH_EVERY_BATCH));
        try (LogSegment segment = LogSegment.open(dir, 0)) {
            assertEquals(10, segment.nextOffset(), "a trailing batch must continue the offset sequence");
            assertEquals(intactSize, Files.size(dir.resolve(LogSegment.fileName(0, ".log"))),
                    "recovery must truncate the offset-discontinuous batch off the file");
            long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-10"));
            assertEquals(10, assigned, "no offset may be reused after recovery");
        }
    }

    @Test
    void rebuildIndexNeverCoversADamagedTail() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 10; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
            long intactSize = segment.sizeInBytes();
            byte[] torn = TestBatches.batch(10, BASE_TIMESTAMP, "torn");
            for (int i = RecordBatch.HEADER_SIZE; i < RecordBatch.HEADER_SIZE + 4; i++) {
                torn[i] = 0;
            }
            writeRawAtEnd(torn);

            // The rebuild applies the same gate as the recovery walk: the damaged
            // batch is not indexed and does not move the log end offset.
            long rebuilt = segment.rebuildIndex();
            assertTrue(rebuilt >= 1, "the trusted prefix must still be indexed");
            assertEquals(10, segment.nextOffset(), "the rebuild must stop at the damaged batch");
            assertEquals(intactSize, segment.sizeInBytes());
            long assigned = segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-10"));
            assertEquals(10, assigned, "the next append overwrites the damaged bytes at the log end");
        }
    }

    private void buildTenBatches() throws IOException {
        try (LogSegment segment = LogSegment.create(dir, 0)) {
            for (int i = 0; i < 10; i++) {
                segment.append(TestBatches.batch(0, BASE_TIMESTAMP, "value-" + i));
            }
        }
    }

    /** Appends raw bytes to the closed segment's log file, as a crashed writer would. */
    private void writeRawAtEnd(byte[] bytes) throws IOException {
        Path logFile = dir.resolve(LogSegment.fileName(0, ".log"));
        try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            channel.write(ByteBuffer.wrap(bytes));
        }
    }
}
