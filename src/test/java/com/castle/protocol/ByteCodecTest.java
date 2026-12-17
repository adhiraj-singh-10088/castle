package com.castle.protocol;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Round-trip and wire-shape tests for the primitive reader/writer pair.
 *
 * <p>Run with: {@code mvn -q -Dtest=ByteCodecTest test}
 */
class ByteCodecTest {

    @Test
    @DisplayName("every primitive survives a write-then-read round trip")
    void roundTripsPrimitives() {
        ByteWriter w = new ByteWriter();
        w.int8(7)
                .int16(300)
                .int32(-5)
                .int64(1L << 40)
                .bool(true)
                .string("hi")
                .string(null)
                .string("")
                .arrayCount(3);

        ByteReader r = new ByteReader(ByteBuffer.wrap(w.toByteArray()));
        assertEquals((byte) 7, r.int8());
        assertEquals((short) 300, r.int16());
        assertEquals(-5, r.int32());
        assertEquals(1L << 40, r.int64());
        assertTrue(r.bool());
        assertEquals("hi", r.string());
        assertNull(r.string());
        assertEquals("", r.string());
        assertEquals(3, r.arrayCount());
        assertEquals(0, r.remaining());
    }

    @Test
    @DisplayName("big-endian by hand: int16 18, int32 1, string \"abc\"")
    void bytesMatchKafkasWireFormat() {
        byte[] actual = new ByteWriter().int16(18).int32(1).string("abc").toByteArray();
        byte[] expected = {0x00, 0x12, 0x00, 0x00, 0x00, 0x01, 0x00, 0x03, 'a', 'b', 'c'};
        assertArrayEquals(expected, actual);
    }

    @Test
    @DisplayName("a null string is length -1, not length 0")
    void nullStringIsMinusOne() {
        byte[] bytes = new ByteWriter().string(null).toByteArray();
        assertEquals((short) -1, ByteBuffer.wrap(bytes).getShort());
    }
}
