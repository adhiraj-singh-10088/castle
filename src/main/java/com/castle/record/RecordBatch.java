package com.castle.record;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import com.castle.protocol.ByteReader;

/**
 * A magic-2 (Message Format v2) record batch, parsed from its bytes.
 *
 * <p>The header is parsed eagerly and validated on construction — the write path
 * needs exactly that: header fields plus CRC, no record decoding. {@link #records()}
 * is the slow path, used by tests, recovery tooling and the dump flow; the broker's
 * append path must never call it.
 *
 * <p>Field order and widths (all big-endian) are the Message Format v2 fixed header:
 * baseOffset(8) batchLength(4) partitionLeaderEpoch(4) magic(1) crc(4) attributes(2)
 * lastOffsetDelta(4) baseTimestamp(8) maxTimestamp(8) producerId(8) producerEpoch(2)
 * baseSequence(4) recordCount(4) — 61 bytes — followed by the record bodies.
 * {@code batchLength} covers everything after the batchLength field itself: the 49
 * remaining header bytes plus the records.
 */
public final class RecordBatch {

    /** Width of the whole fixed header, baseOffset through recordCount. */
    public static final int HEADER_SIZE = 61;
    /** Width of baseOffset + batchLength — the fields a scanner reads to find the next batch. */
    public static final int PREFIX_SIZE = 12;
    /** Header bytes that sit after the batchLength field: HEADER_SIZE - PREFIX_SIZE. */
    public static final int HEADER_AFTER_LENGTH_SIZE = HEADER_SIZE - PREFIX_SIZE;
    /** Byte offset of the attributes field — the first byte the CRC covers. */
    private static final int ATTRIBUTES_OFFSET = 21;
    /** The only magic castle stores. */
    private static final byte MAGIC_V2 = 2;

    private final ByteBuffer bytes;
    private final long baseOffset;
    private final int batchLength;
    private final int partitionLeaderEpoch;
    private final long crc;
    private final short attributes;
    private final int lastOffsetDelta;
    private final long baseTimestamp;
    private final long maxTimestamp;
    private final long producerId;
    private final int producerEpoch;
    private final int baseSequence;
    private final int recordCount;

    private RecordBatch(ByteBuffer bytes, ByteReader header) throws IOException {
        this.bytes = bytes;
        this.baseOffset = header.int64();
        this.batchLength = header.int32();
        this.partitionLeaderEpoch = header.int32();
        int magic = header.int8();
        this.crc = header.int32() & 0xFFFFFFFFL;
        this.attributes = header.int16();
        this.lastOffsetDelta = header.int32();
        this.baseTimestamp = header.int64();
        this.maxTimestamp = header.int64();
        this.producerId = header.int64();
        this.producerEpoch = header.int16();
        this.baseSequence = header.int32();
        this.recordCount = header.int32();

        if (magic != MAGIC_V2) {
            throw new IOException("unsupported record batch magic: " + magic);
        }
        if (recordCount < 0) {
            throw new IOException("negative record count: " + recordCount);
        }
    }

    /**
     * Parses and validates one batch from {@code buffer}, which must hold exactly one
     * batch between position and limit (header plus records, nothing else). Throws
     * {@link IOException} with a reason when the bytes are truncated, the lengths
     * disagree, or the magic is not 2.
     */
    public static RecordBatch parse(ByteBuffer buffer) throws IOException {
        if (buffer.remaining() < PREFIX_SIZE) {
            throw new IOException("truncated record batch: " + buffer.remaining()
                    + " bytes, need at least " + PREFIX_SIZE);
        }
        int start = buffer.position();
        int batchLength = buffer.getInt(start + Long.BYTES);
        // long arithmetic: PREFIX_SIZE + Integer.MAX_VALUE overflows int and would
        // hand slice.limit() a negative bound — an unchecked exception instead of
        // this parser's IOException contract.
        long totalSize = (long) PREFIX_SIZE + batchLength;
        if (batchLength < 0 || totalSize > buffer.remaining()) {
            throw new IOException("batchLength " + batchLength
                    + " exceeds the " + buffer.remaining() + " bytes available");
        }
        if (batchLength < HEADER_AFTER_LENGTH_SIZE) {
            throw new IOException("batchLength " + batchLength
                    + " is too small for the " + HEADER_AFTER_LENGTH_SIZE + "-byte header");
        }
        ByteBuffer slice = buffer.slice().order(buffer.order());
        slice.limit((int) totalSize);
        RecordBatch batch = new RecordBatch(slice, new ByteReader(buffer));
        buffer.position(start + (int) totalSize);
        return batch;
    }

    /**
     * The three header fields a log scan needs — base offset, last offset delta and
     * total size — parsed from the 61-byte fixed header alone. The fetch path walks
     * batches with this: no record byte is read and no whole-batch array is allocated.
     */
    public record BatchSummary(long baseOffset, int lastOffsetDelta, int size) {

        /** baseOffset + lastOffsetDelta: the offset of the batch's last record. */
        public long lastOffset() {
            return baseOffset + lastOffsetDelta;
        }
    }

    /**
     * Parses the fixed header from a buffer holding at least {@link #HEADER_SIZE}
     * bytes, without reading the records. Same magic and length checks as
     * {@link #parse(ByteBuffer)}, applied to the fields the summary carries.
     */
    public static BatchSummary readSummary(ByteBuffer headerBytes) throws IOException {
        if (headerBytes.remaining() < HEADER_SIZE) {
            throw new IOException("truncated record batch header: " + headerBytes.remaining()
                    + " bytes, need " + HEADER_SIZE);
        }
        ByteReader h = new ByteReader(headerBytes);
        long baseOffset = h.int64();
        int batchLength = h.int32();
        h.int32();                                      // partitionLeaderEpoch
        byte magic = h.int8();
        h.int32();                                      // crc
        h.int16();                                      // attributes
        int lastOffsetDelta = h.int32();
        if (magic != MAGIC_V2) {
            throw new IOException("unsupported record batch magic: " + magic);
        }
        if (batchLength < HEADER_AFTER_LENGTH_SIZE) {
            throw new IOException("batchLength " + batchLength
                    + " is too small for the " + HEADER_AFTER_LENGTH_SIZE + "-byte header");
        }
        long total = (long) PREFIX_SIZE + batchLength;
        if (total > Integer.MAX_VALUE) {
            throw new IOException("batchLength " + batchLength + " exceeds the int32 frame limit");
        }
        if (lastOffsetDelta < 0) {
            throw new IOException("negative lastOffsetDelta: " + lastOffsetDelta);
        }
        return new BatchSummary(baseOffset, lastOffsetDelta, (int) total);
    }

    /** Parses exactly one batch from {@code bytes}, the whole array being the batch. */
    public static RecordBatch parse(byte[] bytes) throws IOException {
        return parse(ByteBuffer.wrap(bytes));
    }

    /**
     * Computes the CRC-32C over the batch's CRC scope: the attributes field through the
     * end of the records — everything after the crc field itself. baseOffset,
     * batchLength, partitionLeaderEpoch, magic and crc are excluded, exactly as the
     * Message Format v2 spec requires, so an appended baseOffset does not invalidate
     * the batch.
     */
    public boolean verifyCrc() {
        CRC32C crc32c = new CRC32C();
        ByteBuffer scope = bytes.duplicate();
        scope.position(ATTRIBUTES_OFFSET);
        crc32c.update(scope);
        return crc32c.getValue() == crc;
    }

    /**
     * Decodes the inner records — the path the broker's write path must never take.
     * Offsets and timestamps are absolutised against the batch header; a record that
     * claims an offset beyond {@code lastOffsetDelta}, or bytes that stop mid-record,
     * throw {@link IOException}.
     */
    public List<DefaultRecord> records() throws IOException {
        ByteBuffer buffer = bytes.duplicate();
        buffer.position(HEADER_SIZE);
        List<DefaultRecord> records = new ArrayList<>(recordCount);
        for (int index = 0; index < recordCount; index++) {
            records.add(readRecord(buffer, index));
        }
        if (buffer.hasRemaining()) {
            throw new IOException("record count " + recordCount
                    + " leaves " + buffer.remaining() + " unread bytes");
        }
        return records;
    }

    private DefaultRecord readRecord(ByteBuffer buffer, int index) throws IOException {
        int recordLength = VarInt.read(buffer);
        if (recordLength < 0 || recordLength > buffer.remaining()) {
            throw new IOException("record " + index + " length " + recordLength
                    + " exceeds the " + buffer.remaining() + " bytes available");
        }
        ByteBuffer record = buffer.slice();
        record.limit(recordLength);
        buffer.position(buffer.position() + recordLength);
        DefaultRecord parsed = readRecordBody(record, index);
        if (record.hasRemaining()) {
            throw new IOException("record " + index + " leaves " + record.remaining()
                    + " bytes unread of its declared " + recordLength);
        }
        return parsed;
    }

    private DefaultRecord readRecordBody(ByteBuffer record, int index) throws IOException {
        int attributes = record.get();
        long timestampDelta = VarInt.readLong(record);
        int offsetDelta = VarInt.read(record);
        if (offsetDelta != index) {
            throw new IOException("record " + index + " claims offsetDelta " + offsetDelta);
        }
        int keyLength = VarInt.read(record);
        byte[] key = readBytes(record, keyLength);
        int valueLength = VarInt.read(record);
        byte[] value = readBytes(record, valueLength);
        List<DefaultRecord.Header> headers = readHeaders(record);

        return new DefaultRecord(
                baseOffset + offsetDelta,
                offsetDelta,
                baseTimestamp + timestampDelta,
                timestampDelta,
                attributes,
                key,
                value,
                headers);
    }

    /** Reads {@code length} bytes; the length is a zigzag varint, so -1 means null. */
    private static byte[] readBytes(ByteBuffer record, int length) throws IOException {
        if (length < 0) {
            return null;
        }
        if (length > record.remaining()) {
            throw new IOException("length " + length + " exceeds the " + record.remaining() + " bytes available");
        }
        byte[] bytes = new byte[length];
        record.get(bytes);
        return bytes;
    }

    private static List<DefaultRecord.Header> readHeaders(ByteBuffer record) throws IOException {
        int count = VarInt.read(record);
        if (count < 0 || count > record.remaining()) {
            throw new IOException("header count " + count + " exceeds the bytes available");
        }
        List<DefaultRecord.Header> headers = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int keyLength = VarInt.read(record);
            if (keyLength < 0) {
                throw new IOException("header key cannot be null");
            }
            String key = new String(readBytes(record, keyLength), java.nio.charset.StandardCharsets.UTF_8);
            int valueLength = VarInt.read(record);
            byte[] value = readBytes(record, valueLength);
            headers.add(new DefaultRecord.Header(key, value));
        }
        return headers;
    }

    /** The batch header as one dump-log style line, CRC validated flag included. */
    public String describe() {
        return "baseOffset: " + baseOffset
                + " lastOffset: " + lastOffset()
                + " count: " + recordCount
                + " baseSequence: " + baseSequence
                + " lastSequence: " + (baseSequence + recordCount - 1)
                + " producerId: " + producerId
                + " producerEpoch: " + producerEpoch
                + " partitionLeaderEpoch: " + partitionLeaderEpoch
                + " position: 0"
                + " CreateTime: " + baseTimestamp
                + " maxTimestamp: " + maxTimestamp
                + " size: " + size()
                + " magic: " + MAGIC_V2
                + " compresscodec: " + (attributes == 0 ? "none" : "bits:" + attributes)
                + " crc: " + crc
                + " isvalid: " + verifyCrc();
    }

    public long baseOffset() {
        return baseOffset;
    }

    /** baseOffset + lastOffsetDelta — the offset of the last record in the batch. */
    public long lastOffset() {
        return baseOffset + lastOffsetDelta;
    }

    public int batchLength() {
        return batchLength;
    }

    /** The whole on-disk size: the 12-byte prefix plus batchLength. */
    public int size() {
        return PREFIX_SIZE + batchLength;
    }

    public int partitionLeaderEpoch() {
        return partitionLeaderEpoch;
    }

    public long crc() {
        return crc;
    }

    public short attributes() {
        return attributes;
    }

    public int lastOffsetDelta() {
        return lastOffsetDelta;
    }

    public long baseTimestamp() {
        return baseTimestamp;
    }

    public long maxTimestamp() {
        return maxTimestamp;
    }

    public long producerId() {
        return producerId;
    }

    public int producerEpoch() {
        return producerEpoch;
    }

    public int baseSequence() {
        return baseSequence;
    }

    public int recordCount() {
        return recordCount;
    }
}
