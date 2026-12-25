package com.castle.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Writes Kafka's primitive types into a growable big-endian buffer.
 *
 * <p>Kafka bodies have no field tags and no field-length prefixes: the reader walks fields in a
 * fixed order and stops at the end. A body is therefore only correct if every field is written
 * in the same order and with the same width the schema says. That is what this class is for.
 *
 * <p>Every method returns {@code this} so a response can be built in one chained expression.
 */
public final class ByteWriter {

    private byte[] buffer;
    private int position;

    public ByteWriter() {
        this(64);
    }

    public ByteWriter(int initialCapacity) {
        this.buffer = new byte[initialCapacity];
    }

    private void ensure(int extra) {
        int needed = position + extra;
        if (needed > buffer.length) {
            buffer = Arrays.copyOf(buffer, Math.max(needed, buffer.length * 2));
        }
    }

    /** int8 — one signed byte. Booleans use the same width, 0 or 1. */
    public ByteWriter int8(int value) {
        ensure(1);
        buffer[position++] = (byte) value;
        return this;
    }

    /** int16 — two bytes, big-endian (most significant byte first). */
    public ByteWriter int16(int value) {
        ensure(2);
        buffer[position++] = (byte) (value >>> 8);
        buffer[position++] = (byte) value;
        return this;
    }

    /** int32 — four bytes, big-endian. */
    public ByteWriter int32(int value) {
        ensure(4);
        buffer[position++] = (byte) (value >>> 24);
        buffer[position++] = (byte) (value >>> 16);
        buffer[position++] = (byte) (value >>> 8);
        buffer[position++] = (byte) value;
        return this;
    }

    /** int64 — eight bytes, big-endian. */
    public ByteWriter int64(long value) {
        int32((int) (value >>> 32));
        int32((int) value);
        return this;
    }

    public ByteWriter bool(boolean value) {
        return int8(value ? 1 : 0);
    }

    /**
     * Kafka's nullable string: an int16 byte count followed by UTF-8 bytes.
     * {@code null} is encoded as length -1; the empty string is length 0. They are not the same.
     */
    public ByteWriter string(String value) {
        if (value == null) {
            return int16(-1);
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        int16(bytes.length);
        ensure(bytes.length);
        System.arraycopy(bytes, 0, buffer, position, bytes.length);
        position += bytes.length;
        return this;
    }

    /** Array header: an int32 count. -1 means a null array, which some request fields allow. */
    public ByteWriter arrayCount(int count) {
        return int32(count);
    }

    /**
     * Raw bytes, no length prefix — the payload of a length-prefixed field whose
     * length the caller wrote itself (Kafka's {@code bytes} / {@code records} fields).
     */
    public ByteWriter raw(byte[] bytes) {
        ensure(bytes.length);
        System.arraycopy(bytes, 0, buffer, position, bytes.length);
        position += bytes.length;
        return this;
    }

    /** Bytes written so far — the length of {@link #toByteArray()}. */
    public int size() {
        return position;
    }

    public byte[] toByteArray() {
        return Arrays.copyOf(buffer, position);
    }
}
