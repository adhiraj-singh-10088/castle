package com.castle.record;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * The varint/varlong codec used inside Kafka's record format (magic 2).
 *
 * <p>Two encodings stacked: protobuf base-128 groups (7 data bits per byte, low order
 * first, high bit set on every byte but the last) with zigzag on top, so signed values
 * map to unsigned without a sign byte: -1 becomes 0x01, 1 becomes 0x02, 0 stays 0x00.
 * Every length and delta in an inner record is written through this codec — that is
 * why a null key ({@code -1}) shows up on the wire as a single 0x01 byte.
 *
 * <p>Truncation and over-long encodings are both {@link IOException}: the record
 * format sits at a protocol boundary, so a malformed stream must fail loudly there,
 * not with a {@code BufferUnderflowException} from deep inside a caller.
 */
public final class VarInt {

    /** Longest unsigned varint encoding of an int: 5 groups of 7 bits. */
    public static final int MAX_VARINT_BYTES = 5;
    /** Longest unsigned varlong encoding of a long: 10 groups of 7 bits. */
    public static final int MAX_VARLONG_BYTES = 10;

    private VarInt() {
    }

    /** Zigzag encodes {@code value} and writes it as a base-128 varint. */
    public static void write(ByteBuffer buffer, int value) {
        writeUnsigned(buffer, ((long) value << 1) ^ (value >> 31));
    }

    /** Zigzag encodes {@code value} and writes it as a base-128 varlong. */
    public static void writeLong(ByteBuffer buffer, long value) {
        writeUnsigned(buffer, (value << 1) ^ (value >> 63));
    }

    /** Number of bytes {@link #write(ByteBuffer, int)} will emit for {@code value}. */
    public static int sizeOfVarint(int value) {
        return sizeOfUnsigned(((long) value << 1) ^ (value >> 31));
    }

    /** Number of bytes {@link #writeLong(ByteBuffer, long)} will emit for {@code value}. */
    public static int sizeOfVarlong(long value) {
        return sizeOfUnsigned((value << 1) ^ (value >> 63));
    }

    /** Reads a varint, un-zigzags it, and returns the signed int. */
    public static int read(ByteBuffer buffer) throws IOException {
        long unsigned = readUnsigned(buffer, MAX_VARINT_BYTES);
        return (int) ((unsigned >>> 1) ^ -(unsigned & 1));
    }

    /** Reads a varlong, un-zigzags it, and returns the signed long. */
    public static long readLong(ByteBuffer buffer) throws IOException {
        long unsigned = readUnsigned(buffer, MAX_VARLONG_BYTES);
        return (unsigned >>> 1) ^ -(unsigned & 1);
    }

    private static void writeUnsigned(ByteBuffer buffer, long unsigned) {
        while ((unsigned & ~0x7FL) != 0) {
            buffer.put((byte) ((unsigned & 0x7F) | 0x80));
            unsigned >>>= 7;
        }
        buffer.put((byte) unsigned);
    }

    private static int sizeOfUnsigned(long unsigned) {
        int bytes = 1;
        while ((unsigned & ~0x7FL) != 0) {
            bytes++;
            unsigned >>>= 7;
        }
        return bytes;
    }

    /**
     * Reads an unsigned base-128 value of at most {@code maxBytes} bytes and returns it
     * un-decoded (still zigzagged). A stream that ends mid-varint or runs past the
     * encoding limit throws {@link IOException}.
     */
    private static long readUnsigned(ByteBuffer buffer, int maxBytes) throws IOException {
        long result = 0;
        int shift = 0;
        while (true) {
            if (shift >= maxBytes * 7) {
                throw new IOException("varint longer than " + maxBytes + " bytes");
            }
            byte current;
            try {
                current = buffer.get();
            } catch (java.nio.BufferUnderflowException e) {
                throw new IOException("truncated varint", e);
            }
            result |= (long) (current & 0x7F) << shift;
            if ((current & 0x80) == 0) {
                return result;
            }
            shift += 7;
        }
    }
}
