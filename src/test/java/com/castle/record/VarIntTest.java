package com.castle.record;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Random;

import org.junit.jupiter.api.Test;

/**
 * Property-style round-trip and malformed-input tests for the record-format varint.
 * The interesting cases are the zigzag boundaries — where -1 flips to 0x01 and where
 * an encoding crosses from one byte to two — plus randomly seeded round-trips.
 */
class VarIntTest {

    @Test
    void zigzagBoundaryValuesRoundTrip() throws IOException {
        int[] boundaries = {
                0, -1, 1, -2, 2, 63, 64, -64, -65, 127, 128,
                Integer.MAX_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE - 1, Integer.MIN_VALUE + 1,
        };
        for (int value : boundaries) {
            ByteBuffer buffer = ByteBuffer.allocate(VarInt.MAX_VARINT_BYTES);
            VarInt.write(buffer, value);
            assertEquals(VarInt.sizeOfVarint(value), buffer.position(), "sizeOfVarint(" + value + ")");
            buffer.flip();
            assertEquals(value, VarInt.read(buffer), "varint round trip for " + value);
            assertEquals(0, buffer.remaining(), "varint for " + value + " must consume exactly its bytes");
        }
    }

    @Test
    void varlongBoundaryValuesRoundTrip() throws IOException {
        long[] boundaries = {
                0L, -1L, 1L, 63L, 64L, -64L, 8191L, 8192L,
                Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1,
        };
        for (long value : boundaries) {
            ByteBuffer buffer = ByteBuffer.allocate(VarInt.MAX_VARLONG_BYTES);
            VarInt.writeLong(buffer, value);
            assertEquals(VarInt.sizeOfVarlong(value), buffer.position(), "sizeOfVarlong(" + value + ")");
            buffer.flip();
            assertEquals(value, VarInt.readLong(buffer), "varlong round trip for " + value);
            assertEquals(0, buffer.remaining(), "varlong for " + value + " must consume exactly its bytes");
        }
    }

    @Test
    void knownEncodingsMatchKafkasWireBytes() {
        // Kafka's ByteUtils semantics, verified against the captured fixture's records:
        // 0 -> 0x00, 1 -> 0x02, 2 -> 0x04, 14 -> 0x1c, 18 -> 0x24, -1 -> 0x01.
        assertArrayEquals(new byte[] {0x00}, encoded(0));
        assertArrayEquals(new byte[] {0x01}, encoded(-1));
        assertArrayEquals(new byte[] {0x02}, encoded(1));
        assertArrayEquals(new byte[] {0x04}, encoded(2));
        assertArrayEquals(new byte[] {0x1c}, encoded(14));
        assertArrayEquals(new byte[] {0x24}, encoded(18));
    }

    private byte[] encoded(int value) {
        ByteBuffer buffer = ByteBuffer.allocate(VarInt.MAX_VARINT_BYTES);
        VarInt.write(buffer, value);
        byte[] bytes = new byte[buffer.position()];
        buffer.flip();
        buffer.get(bytes);
        return bytes;
    }
    @Test
    void randomIntsRoundTrip() throws IOException {
        Random random = new Random(0xCA571E); // fixed seed: a failure is reproducible
        for (int i = 0; i < 10_000; i++) {
            int value = random.nextInt();
            ByteBuffer buffer = ByteBuffer.allocate(VarInt.MAX_VARINT_BYTES);
            VarInt.write(buffer, value);
            buffer.flip();
            assertEquals(value, VarInt.read(buffer), "varint round trip for " + value);
        }
    }

    @Test
    void randomLongsRoundTrip() throws IOException {
        Random random = new Random(0xCA571EL);
        for (int i = 0; i < 10_000; i++) {
            long value = random.nextLong();
            ByteBuffer buffer = ByteBuffer.allocate(VarInt.MAX_VARLONG_BYTES);
            VarInt.writeLong(buffer, value);
            buffer.flip();
            assertEquals(value, VarInt.readLong(buffer), "varlong round trip for " + value);
        }
    }

    @Test
    void truncatedVarintThrowsInsteadOfUnderflowing() {
        // Every proper truncation of a multi-byte encoding must fail loudly.
        for (int value : new int[] {128, 16_384, Integer.MIN_VALUE}) {
            ByteBuffer buffer = ByteBuffer.allocate(VarInt.MAX_VARINT_BYTES);
            VarInt.write(buffer, value);
            byte[] encoded = new byte[buffer.position()];
            buffer.flip();
            buffer.get(encoded);
            for (int cut = 1; cut < encoded.length; cut++) {
                byte[] truncated = java.util.Arrays.copyOf(encoded, cut);
                assertThrows(IOException.class,
                        () -> VarInt.read(ByteBuffer.wrap(truncated)),
                        "truncated varint of " + value + " at " + cut + " bytes");
            }
        }
    }

    @Test
    void overLongEncodingThrows() {
        // 0x80 x5 is five continuation bytes with no terminator — never a valid int.
        byte[] overlong = new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x00};
        assertThrows(IOException.class, () -> VarInt.read(ByteBuffer.wrap(overlong)));
        byte[] overlongLong = new byte[11];
        overlongLong[10] = 0x00;
        for (int i = 0; i < 10; i++) {
            overlongLong[i] = (byte) 0x80;
        }
        assertThrows(IOException.class, () -> VarInt.readLong(ByteBuffer.wrap(overlongLong)));
        // zigzag(Long.MIN_VALUE) = 0xFFFFFFFFFFFFFFFF: nine 0xFF continuation bytes, 0x01 terminator.
        byte[] maximal = new byte[VarInt.MAX_VARLONG_BYTES];
        for (int i = 0; i < 9; i++) {
            maximal[i] = (byte) 0xFF;
        }
        maximal[9] = 0x01;
        ByteBuffer buffer = ByteBuffer.wrap(maximal);
        long decoded = assertDoesNotThrow(() -> VarInt.readLong(buffer));
        buffer.flip();
        assertEquals(Long.MIN_VALUE, decoded);
    }
}
