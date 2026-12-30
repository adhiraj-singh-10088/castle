package com.castle.record;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Writes magic-2 record batches for the broker's own internal records — the
 * {@code __consumer_offsets}-style offsets log (Week 6).
 *
 * <p><b>Why a writer exists in src/main at all.</b> Producer batches are stored
 * verbatim and this class never touches them: the data write path still validates a
 * received batch's header and CRC and appends its bytes unchanged. The offsets log is
 * a different case — the broker is the <em>producer</em> of that internal topic (as
 * Kafka's GroupMetadataManager is the producer of {@code __consumer_offsets}), so it
 * has to serialise its own key/value records. It uses the same wire format as user
 * data so the log is a real record log: {@code kafka-dump-log.sh} can read it, and
 * the existing {@link RecordBatch} parser and CRC-32C validation apply unchanged.
 *
 * <p>Layout is the one in docs/02-record-batch.md: a 61-byte fixed header, then
 * varint-length records (attributes, timestampDelta, offsetDelta, keyLength,
 * valueLength, headersCount). Every record gets offsetDelta i and timestampDelta 0;
 * the batch's baseOffset is 0 here and the log rewrites it on append, exactly as it
 * does for producer batches. Producer id, epoch and sequence carry the "none" values.
 */
public final class RecordBatchWriter {

    /** Offset of the attributes field (21) — the first byte CRC-32C covers. */
    private static final int ATTRIBUTES_OFFSET = 21;
    /** Offset of the crc field (17), patched after the body is built. */
    private static final int CRC_OFFSET = 17;
    /** Offset of the batchLength field (8), patched after the body is built. */
    private static final int BATCH_LENGTH_OFFSET = 8;

    /** One record's key and value bytes; either may be null (length -1 on the wire). */
    public record Record(byte[] key, byte[] value) {
    }

    private RecordBatchWriter() {
    }

    /** One batch with a single record — the offsets log appends one commit per batch. */
    public static byte[] single(long timestamp, byte[] key, byte[] value) {
        return batch(timestamp, List.of(new Record(key, value)));
    }

    /**
     * One uncompressed magic-2 batch holding {@code records} in order: record i gets
     * offsetDelta i, all timestamps are {@code timestamp} (timestampDelta 0,
     * maxTimestamp = baseTimestamp), attributes 0 (CreateTime, no compression).
     */
    public static byte[] batch(long timestamp, List<Record> records) {
        if (records.isEmpty()) {
            throw new IllegalArgumentException("a record batch needs at least one record");
        }
        int recordsBytes = 0;
        for (int i = 0; i < records.size(); i++) {
            Record record = records.get(i);
            int bodyLength = bodyLength(record.key(), record.value(), i);
            recordsBytes += VarInt.sizeOfVarint(bodyLength) + bodyLength;
        }
        int total = RecordBatch.HEADER_SIZE + recordsBytes;
        ByteBuffer batch = ByteBuffer.allocate(total);
        batch.putLong(0L);                              // baseOffset — the log patches this on append
        batch.putInt(total - RecordBatch.PREFIX_SIZE);  // batchLength: everything after itself
        batch.putInt(-1);                               // partitionLeaderEpoch: none
        batch.put((byte) 2);                            // magic: Message Format v2
        batch.putInt(0);                                // crc — patched below
        batch.putShort((short) 0);                      // attributes: CreateTime, no compression
        batch.putInt(records.size() - 1);               // lastOffsetDelta
        batch.putLong(timestamp);                       // baseTimestamp
        batch.putLong(timestamp);                       // maxTimestamp (every timestampDelta is 0)
        batch.putLong(-1L);                             // producerId: none
        batch.putShort((short) -1);                     // producerEpoch: none
        batch.putInt(-1);                               // baseSequence: none
        batch.putInt(records.size());                   // recordCount
        for (int i = 0; i < records.size(); i++) {
            Record record = records.get(i);
            VarInt.write(batch, bodyLength(record.key(), record.value(), i));
            batch.put((byte) 0);                        // attributes: unused
            VarInt.writeLong(batch, 0L);                // timestampDelta
            VarInt.write(batch, i);                     // offsetDelta
            writeBytes(batch, record.key());
            writeBytes(batch, record.value());
            VarInt.write(batch, 0);                     // headersCount: none
        }
        if (batch.position() != total) {
            throw new IllegalStateException("batch size drift: built " + batch.position() + " of " + total);
        }
        batch.putInt(BATCH_LENGTH_OFFSET, total - RecordBatch.PREFIX_SIZE);
        CRC32C crc = new CRC32C();
        crc.update(batch.array(), ATTRIBUTES_OFFSET, total - ATTRIBUTES_OFFSET);
        batch.putInt(CRC_OFFSET, (int) crc.getValue());
        return batch.array();
    }

    private static int bodyLength(byte[] key, byte[] value, int offsetDelta) {
        return 1                                  // attributes
                + VarInt.sizeOfVarlong(0L)        // timestampDelta
                + VarInt.sizeOfVarint(offsetDelta)
                + lengthSize(key) + lengthSize(value)
                + 1;                              // headersCount
    }

    private static int lengthSize(byte[] bytes) {
        return bytes == null ? 1 : VarInt.sizeOfVarint(bytes.length) + bytes.length;
    }

    private static void writeBytes(ByteBuffer buffer, byte[] bytes) {
        if (bytes == null) {
            VarInt.write(buffer, -1);
        } else {
            VarInt.write(buffer, bytes.length);
            buffer.put(bytes);
        }
    }
}
