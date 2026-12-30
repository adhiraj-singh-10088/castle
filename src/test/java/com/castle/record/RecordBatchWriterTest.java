package com.castle.record;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The broker-internal batch writer (offsets log): bytes written must parse back through
 * the same {@link RecordBatch} parser and CRC-32C check the data path uses — a real
 * record batch, not a private format.
 *
 * <p>Run with: {@code mvn -q -Dtest=RecordBatchWriterTest test}
 */
class RecordBatchWriterTest {

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("a written batch parses as magic 2 with a valid CRC and round-trips its records")
    void roundTrips() throws IOException {
        long timestamp = 1_700_000_000_000L;
        byte[] bytes = RecordBatchWriter.batch(timestamp, List.of(
                new RecordBatchWriter.Record(utf8("k1"), utf8("value-one")),
                new RecordBatchWriter.Record(utf8("k2"), utf8("value-two"))));
        RecordBatch batch = RecordBatch.parse(bytes);
        assertTrue(batch.verifyCrc());
        assertEquals(0, batch.baseOffset());
        assertEquals(bytes.length, batch.size());
        assertEquals(2, batch.recordCount());
        assertEquals(1, batch.lastOffsetDelta());
        assertEquals(timestamp, batch.baseTimestamp());
        assertEquals(timestamp, batch.maxTimestamp());
        assertEquals(0, batch.attributes());
        assertEquals(-1, batch.producerId());
        assertEquals(-1, batch.producerEpoch());
        assertEquals(-1, batch.baseSequence());
        assertEquals(-1, batch.partitionLeaderEpoch());

        List<DefaultRecord> records = batch.records();
        assertEquals(2, records.size());
        assertEquals("k1", records.get(0).keyAsString());
        assertEquals("value-one", records.get(0).valueAsString());
        assertEquals(0, records.get(0).offsetDelta());
        assertEquals(timestamp, records.get(0).timestamp());
        assertEquals("k2", records.get(1).keyAsString());
        assertEquals("value-two", records.get(1).valueAsString());
        assertEquals(1, records.get(1).offsetDelta());
    }

    @Test
    @DisplayName("single() builds a one-record batch — what the offsets log appends per commit")
    void singleRecordBatch() throws IOException {
        byte[] bytes = RecordBatchWriter.single(42L, utf8("key"), utf8("val"));
        RecordBatch batch = RecordBatch.parse(bytes);
        assertTrue(batch.verifyCrc());
        assertEquals(1, batch.recordCount());
        assertEquals(42L, batch.baseTimestamp());
        assertEquals(1, batch.records().size());
        assertEquals("key", batch.records().get(0).keyAsString());
        assertEquals("val", batch.records().get(0).valueAsString());
    }

    @Test
    @DisplayName("null key and null value use the varint -1 encoding")
    void nullKeyAndValue() throws IOException {
        byte[] bytes = RecordBatchWriter.batch(1L, List.of(
                new RecordBatchWriter.Record(null, utf8("no-key")),
                new RecordBatchWriter.Record(utf8("no-value"), null)));
        RecordBatch batch = RecordBatch.parse(bytes);
        assertTrue(batch.verifyCrc());
        List<DefaultRecord> records = batch.records();
        assertNull(records.get(0).key());
        assertArrayEquals(utf8("no-key"), records.get(0).value());
        assertNull(records.get(1).value());
        assertArrayEquals(utf8("no-value"), records.get(1).key());
    }

    @Test
    @DisplayName("more than 64 records: offsetDelta varint widths grow and the batch still parses")
    void wideOffsetDeltas() throws IOException {
        List<RecordBatchWriter.Record> records = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            records.add(new RecordBatchWriter.Record(utf8("key-" + i), utf8("value-" + i)));
        }
        byte[] bytes = RecordBatchWriter.batch(7L, records);
        RecordBatch batch = RecordBatch.parse(bytes);
        assertTrue(batch.verifyCrc());
        assertEquals(300, batch.recordCount());
        assertEquals(299, batch.lastOffsetDelta());
        List<DefaultRecord> decoded = batch.records();
        assertEquals(300, decoded.size());
        for (int i = 0; i < 300; i++) {
            assertEquals(i, decoded.get(i).offsetDelta());
            assertEquals("key-" + i, decoded.get(i).keyAsString());
            assertEquals("value-" + i, decoded.get(i).valueAsString());
        }
    }

    @Test
    @DisplayName("an empty record list is refused — the log never appends an empty batch")
    void emptyBatchRefused() {
        assertThrows(IllegalArgumentException.class, () -> RecordBatchWriter.batch(1L, List.of()));
    }
}
