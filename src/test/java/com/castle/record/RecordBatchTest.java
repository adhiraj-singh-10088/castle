package com.castle.record;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * The captured-batch tests: every assertion value comes from
 * {@code kafka-dump-log.sh --print-data-log} run against the same bytes, so the
 * parser is checked field for field against Kafka's own tool. The fixture is the
 * first 128 bytes of the reference broker's {@code castle-week3-0} segment
 * (regeneration command documented in {@code docs/02-record-batch.md}).
 */
class RecordBatchTest {

    /** The one batch in the fixture: 3 records, dump-log header line quoted in docs/02. */
    private static final byte[] FIXTURE = RecordBatchFixture.bytes();

    @Test
    void headerFieldsMatchKafkaDumpLog() throws IOException {
        RecordBatch batch = RecordBatch.parse(FIXTURE);

        // From dump-log: "baseOffset: 0 lastOffset: 2 count: 3 baseSequence: 0
        // lastSequence: 2 producerId: 1000 producerEpoch: 0 partitionLeaderEpoch: 0
        // position: 0 CreateTime: 1798117007382 size: 128 magic: 2
        // compresscodec: none crc: 4113518254 isvalid: true"
        assertEquals(0L, batch.baseOffset());
        assertEquals(2L, batch.lastOffset());
        assertEquals(3, batch.recordCount());
        assertEquals(0, batch.baseSequence());
        assertEquals(0, batch.partitionLeaderEpoch());
        assertEquals(1000L, batch.producerId());
        assertEquals(0, batch.producerEpoch());
        assertEquals(0, batch.attributes());
        assertEquals(2, batch.lastOffsetDelta());
        assertEquals(116, batch.batchLength());
        assertEquals(128, batch.size());
        assertEquals(4113518254L, batch.crc());
        assertTrue(batch.verifyCrc(), "dump-log says isvalid: true, so the CRC must verify");
    }

    @Test
    void timestampsMatchDumpLog() throws IOException {
        RecordBatch batch = RecordBatch.parse(FIXTURE);
        assertEquals(1798117007364L, batch.baseTimestamp());
        assertEquals(1798117007382L, batch.maxTimestamp());
    }

    @Test
    void recordsMatchDumpLogPayloadLines() throws IOException {
        List<DefaultRecord> records = RecordBatch.parse(FIXTURE).records();

        // dump-log: "| offset: 0 CreateTime: 1798117007364 keySize: -1 valueSize: 14
        //            sequence: 0 headerKeys: [] payload: hello-castle-1"  (and 2 more)
        assertEquals(3, records.size());
        assertEquals("offset: 0 CreateTime: 1798117007364 keySize: -1 valueSize: 14"
                + " headerKeys: [] payload: hello-castle-1", records.get(0).describe());
        assertEquals("offset: 1 CreateTime: 1798117007382 keySize: -1 valueSize: 14"
                + " headerKeys: [] payload: hello-castle-2", records.get(1).describe());
        assertEquals("offset: 2 CreateTime: 1798117007382 keySize: -1 valueSize: 18"
                + " headerKeys: [] payload: hello-castle-three", records.get(2).describe());
    }

    @Test
    void recordOffsetsAndTimestampsAreAbsolutised() throws IOException {
        List<DefaultRecord> records = RecordBatch.parse(FIXTURE).records();

        assertEquals(0L, records.get(0).offset());
        assertEquals(1L, records.get(1).offset());
        assertEquals(2L, records.get(2).offset());
        assertEquals(1798117007364L, records.get(0).timestamp());
        assertEquals(1798117007382L, records.get(1).timestamp());
        assertEquals(1798117007382L, records.get(2).timestamp());
        for (DefaultRecord record : records) {
            assertNullKeysAndHeaders(record);
        }
    }

    private void assertNullKeysAndHeaders(DefaultRecord record) {
        assertEquals(-1, record.key() == null ? -1 : record.key().length, "keySize -1 means a null key");
        assertEquals(0, record.headers().size(), "headerKeys: [] in dump-log");
    }

    @Test
    void parsesTwoAdjacentBatchesInOneBuffer() throws IOException {
        ByteBuffer two = ByteBuffer.allocate(FIXTURE.length * 2);
        two.put(FIXTURE);
        two.put(FIXTURE);
        two.flip();

        RecordBatch first = RecordBatch.parse(two);
        assertEquals(128, two.position(), "the caller's cursor must land on the next batch");
        RecordBatch second = RecordBatch.parse(two);
        assertEquals(0, two.remaining());

        assertEquals(0L, first.baseOffset());
        assertEquals(0L, second.baseOffset());
        assertTrue(first.verifyCrc() && second.verifyCrc());
    }

    @Test
    void truncatedOrOversizedBatchesAreRejected() {
        // Fewer than the 12-byte prefix.
        assertThrows(IOException.class, () -> RecordBatch.parse(new byte[11]));
        // batchLength claims more bytes than are present — the torn-write shape.
        ByteBuffer torn = ByteBuffer.allocate(40);
        assertThrows(IOException.class, () -> RecordBatch.parse(torn));
        // A valid prefix whose batchLength lies about the body size.
        byte[] lying = FIXTURE.clone();
        lying[8] = 0x75; // batchLength 117 instead of 116
        assertThrows(IOException.class, () -> RecordBatch.parse(lying));
        // Magic 1 (v1 batches) is not a castle batch.
        byte[] oldMagic = FIXTURE.clone();
        oldMagic[16] = 1;
        assertThrows(IOException.class, () -> RecordBatch.parse(oldMagic));
    }

    @Test
    void anOverflowingBatchLengthThrowsIOExceptionNotUnchecked() {
        // batchLength = Integer.MAX_VALUE used to overflow PREFIX_SIZE + batchLength
        // negative, slip past every guard and die in slice.limit() with an unchecked
        // IllegalArgumentException — which the append path (IOException-only catch)
        // would never map to CORRUPT_MESSAGE.
        ByteBuffer overflow = ByteBuffer.allocate(RecordBatch.PREFIX_SIZE + 8);
        overflow.putLong(0, 0L);
        overflow.putInt(Long.BYTES, Integer.MAX_VALUE);
        assertThrows(IOException.class, () -> RecordBatch.parse(overflow));

        // The largest still-illegal length: exactly 4 GB of header-minus-prefix.
        ByteBuffer huge = ByteBuffer.allocate(RecordBatch.PREFIX_SIZE + 8);
        huge.putLong(0, 0L);
        huge.putInt(Long.BYTES, Integer.MAX_VALUE - RecordBatch.PREFIX_SIZE);
        assertThrows(IOException.class, () -> RecordBatch.parse(huge));
    }

    @Test
    void aBatchWithTrailingBytesStillParsesItsOwnSlice() throws IOException {
        // A segment scanner hands the parser a window that may extend past this batch;
        // the CRC scope and size() must stop at the declared batchLength.
        ByteBuffer window = ByteBuffer.allocate(FIXTURE.length + 16);
        window.put(FIXTURE);
        window.put(new byte[16]);
        window.flip();

        RecordBatch batch = RecordBatch.parse(window);
        assertEquals(128, batch.size());
        assertTrue(batch.verifyCrc(), "trailing bytes beyond batchLength are not CRC scope");
    }

    @Test
    void keyedRecordsRoundTripKeyAsString() throws IOException {
        // Review follow-up (b): the fixture's records all carry null keys, so the decode
        // path's key handling gets its own case — one present key, one null key.
        byte[] bytes = TestBatches.batchWithKeys(0, 1798117007364L,
                new String[] {"k-0", null}, new String[] {"v-0", "v-1"});
        RecordBatch batch = RecordBatch.parse(bytes);
        assertTrue(batch.verifyCrc());
        List<DefaultRecord> records = batch.records();
        assertEquals(2, records.size());
        assertEquals("k-0", records.get(0).keyAsString());
        assertEquals("v-0", records.get(0).valueAsString());
        assertNull(records.get(1).keyAsString());
        assertEquals("v-1", records.get(1).valueAsString());
        assertEquals(0L, records.get(0).offset());
        assertEquals(1L, records.get(1).offset());
    }

    @Test
    void describeLineMatchesDumpLogShape() throws IOException {
        RecordBatch batch = RecordBatch.parse(FIXTURE);
        String line = batch.describe();
        // Same fields dump-log prints, same order, from our parse — not a copy of the tool.
        assertEquals("baseOffset: 0 lastOffset: 2 count: 3 baseSequence: 0 lastSequence: 2"
                + " producerId: 1000 producerEpoch: 0 partitionLeaderEpoch: 0 position: 0"
                + " CreateTime: 1798117007364 maxTimestamp: 1798117007382 size: 128 magic: 2"
                + " compresscodec: none crc: 4113518254 isvalid: true", line);
        assertFalse(line.isEmpty());
    }
}
