package com.castle.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Reads Kafka's primitive types from a {@link ByteBuffer} positioned at the first field.
 *
 * <p>Every read is relative: it advances the buffer's position by exactly the field width.
 * Nothing is re-read, so fields must be consumed in schema order. The buffer is big-endian
 * by default in Java — the same order Kafka uses on the wire.
 */
public final class ByteReader {

    private final ByteBuffer buffer;

    public ByteReader(ByteBuffer buffer) {
        this.buffer = buffer;
    }

    public byte int8() {
        return buffer.get();
    }

    public short int16() {
        return buffer.getShort();
    }

    public int int32() {
        return buffer.getInt();
    }

    public long int64() {
        return buffer.getLong();
    }

    public boolean bool() {
        return buffer.get() != 0;
    }

    /** Nullable string: int16 length then UTF-8; length -1 returns {@code null}. */
    public String string() {
        short length = buffer.getShort();
        if (length < 0) {
            return null;
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** Array header: int32 count. A count of -1 means the array itself is null. */
    public int arrayCount() {
        return buffer.getInt();
    }

    /**
     * Reads exactly {@code length} raw bytes — the payload of a length-prefixed
     * field whose length the caller has already validated against {@link #remaining()}.
     */
    public byte[] bytes(int length) {
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    /** Bytes left unread — should be 0 once a whole body has been consumed. */
    public int remaining() {
        return buffer.remaining();
    }
}
