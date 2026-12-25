package com.castle.record;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * Test-only magic-2 batch writer — the mirror image of {@link RecordBatch} for building
 * synthetic batches (1000-append soak tests, corruption drills). Lives in src/test only:
 * the broker itself must never re-serialise a batch, so no batch writer exists in
 * src/main.
 *
 * <p>Layout is the one documented in docs/02-record-batch.md: 61-byte fixed header, then
 * varint-length records (attributes, timestampDelta, offsetDelta, keyLength=-1, value,
 * headersCount=0), CRC-32C over attributes..end computed last.
 */
public final class TestBatches {

    private TestBatches() {
    }

    /**
     * Builds one uncompressed batch with one record per {@code value}. Record i gets
     * offsetDelta i and timestampDelta i, so after the broker assigns baseOffset the
     * record at offset N carries value[N]. producerId/epoch/sequence are the "none"
     * values (-1) and partitionLeaderEpoch is -1, the pre-append on-disk state.
     */
    public static byte[] batch(long baseOffset, long baseTimestamp, String... values) {
        return batchWithRecordCount(baseOffset, baseTimestamp, values.length, values);
    }

    /**
     * Like {@link #batch} but each record carries a key: {@code keys[i]} for record i,
     * or a null key when the array element is null. UTF-8, as the format stores them.
     */
    public static byte[] batchWithKeys(long baseOffset, long baseTimestamp, String[] keys, String[] values) {
        if (values.length == 0 || keys.length != values.length) {
            throw new IllegalArgumentException("keys and values must be non-empty and the same length");
        }
        return build(baseOffset, baseTimestamp, values.length, values, keys);
    }

    /**
     * Like {@link #batch} but with an explicit {@code recordCount} field, for the
     * header-vs-body mismatch drills: a CRC-valid batch whose recordCount disagrees
     * with its record bodies is exactly the input that distinguishes advancing by
     * {@code lastOffsetDelta} from advancing by {@code recordCount}.
     */
    public static byte[] batchWithRecordCount(long baseOffset, long baseTimestamp, int recordCount,
            String... values) {
        if (values.length == 0) {
            throw new IllegalArgumentException("a data batch needs at least one record");
        }
        return build(baseOffset, baseTimestamp, recordCount, values, null);
    }

    private static byte[] build(long baseOffset, long baseTimestamp, int recordCount, String[] values,
            String[] keys) {
        ByteBuffer records = ByteBuffer.allocate(1024 * values.length);
        for (int i = 0; i < values.length; i++) {
            byte[] key = keys == null || keys[i] == null
                    ? null
                    : keys[i].getBytes(java.nio.charset.StandardCharsets.UTF_8);
            writeRecord(records, i, key, values[i].getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        ByteBuffer batch = ByteBuffer.allocate(RecordBatch.HEADER_SIZE + records.position());
        batch.putLong(baseOffset);
        batch.putInt(0); // batchLength, patched below
        batch.putInt(-1); // partitionLeaderEpoch
        batch.put((byte) 2); // magic
        batch.putInt(0); // crc, patched below
        batch.putShort((short) 0); // attributes
        batch.putInt(values.length - 1); // lastOffsetDelta — stays honest
        batch.putLong(baseTimestamp);
        batch.putLong(baseTimestamp + values.length - 1); // maxTimestamp
        batch.putLong(-1); // producerId
        batch.putShort((short) -1); // producerEpoch
        batch.putInt(-1); // baseSequence
        batch.putInt(recordCount); // recordCount — may disagree with the body
        records.flip();
        batch.put(records);

        // batchLength: everything after the batchLength field.
        batch.putInt(8, batch.position() - RecordBatch.PREFIX_SIZE);
        // CRC-32C scope: the attributes field (21) through the end.
        CRC32C crc = new CRC32C();
        crc.update(batch.array(), RecordBatch.HEADER_SIZE - 40, batch.position() - (RecordBatch.HEADER_SIZE - 40));
        batch.putInt(17, (int) crc.getValue());
        return batch.array();
    }

    private static void writeRecord(ByteBuffer records, int offsetDelta, byte[] key, byte[] value) {
        ByteBuffer body = ByteBuffer.allocate(value.length + (key == null ? 0 : key.length) + 32);
        body.put((byte) 0); // attributes
        VarInt.writeLong(body, offsetDelta); // timestampDelta
        VarInt.write(body, offsetDelta); // offsetDelta
        if (key == null) {
            VarInt.write(body, -1); // keyLength: null key
        } else {
            VarInt.write(body, key.length);
            body.put(key);
        }
        VarInt.write(body, value.length);
        body.put(value);
        VarInt.write(body, 0); // headersCount
        int length = body.position();
        VarInt.write(records, length);
        body.flip();
        records.put(body);
    }
}
