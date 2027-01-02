package com.castle.network;

import com.castle.protocol.Header;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The acceptance test for today's work. Every case here is a real thing a socket does.
 *
 * <p>Run it with: {@code mvn -q -Dtest=RequestFrameTest test}
 */
class RequestFrameTest {

    @Test
    @DisplayName("reads the length prefix, then exactly that many bytes")
    void readsOneFrame() throws IOException {
        byte[] wire = {0, 0, 0, 4, 1, 2, 3, 4};   // length=4, body=[1,2,3,4]
        byte[] frame = RequestFrame.read(new DataInputStream(new ByteArrayInputStream(wire)));
        assertArrayEquals(new byte[]{1, 2, 3, 4}, frame);
    }

    @Test
    @DisplayName("a zero-length frame is legal and returns an empty array")
    void readsEmptyFrame() throws IOException {
        byte[] wire = {0, 0, 0, 0};
        byte[] frame = RequestFrame.read(new DataInputStream(new ByteArrayInputStream(wire)));
        assertEquals(0, frame.length);
    }

    @Test
    @DisplayName("clean end of stream returns null, not an exception")
    void cleanEofReturnsNull() throws IOException {
        byte[] wire = {0, 0, 0, 2, 9, 9};         // one complete frame, then nothing
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(wire));

        assertArrayEquals(new byte[]{9, 9}, RequestFrame.read(in));
        assertNull(RequestFrame.read(in), "second call should see a clean EOF and return null");
    }

    @Test
    @DisplayName("a truncated body throws EOFException — a half frame is a failure, not an EOF")
    void truncatedBodyThrows() {
        byte[] wire = {0, 0, 0, 10, 1, 2, 3};     // claims 10 bytes, supplies 3
        assertThrows(EOFException.class,
                () -> RequestFrame.read(new DataInputStream(new ByteArrayInputStream(wire))));
    }

    @Test
    @DisplayName("survives a stream that dribbles one byte per read")
    void handlesPartialReads() throws IOException {
        byte[] wire = {0, 0, 0, 5, 10, 20, 30, 40, 50};
        DataInputStream dribble = new DataInputStream(new OneByteAtATime(new ByteArrayInputStream(wire)));
        assertArrayEquals(new byte[]{10, 20, 30, 40, 50}, RequestFrame.read(dribble));
    }

    @Test
    @DisplayName("a negative length is corruption, not a message")
    void negativeLengthRejected() {
        byte[] wire = {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
        assertThrows(IOException.class,
                () -> RequestFrame.read(new DataInputStream(new ByteArrayInputStream(wire))));
    }

    @Test
    @DisplayName("encode builds length + v1 header + body — read and Header.parse recover exactly that")
    void encodeRoundTrips() throws IOException {
        Header header = new Header((short) 1, (short) 11, 42, "castle-follower-2");
        byte[] body = {9, 8, 7};

        byte[] frame = RequestFrame.encode(header, body);

        assertEquals(frame.length - 4, ByteBuffer.wrap(frame, 0, 4).getInt(), "length prefix covers header + body");
        ByteBuffer buffer = ByteBuffer.wrap(frame, 4, frame.length - 4);
        assertEquals(header, Header.parse(buffer));
        assertEquals(3, buffer.remaining());
        assertEquals(9, buffer.get());
        assertEquals(8, buffer.get());
        assertEquals(7, buffer.get());

        byte[] readBack = RequestFrame.read(new DataInputStream(new ByteArrayInputStream(frame)));
        assertEquals(frame.length - 4, readBack.length, "read() strips the same length prefix");
        assertEquals(header, Header.parse(ByteBuffer.wrap(readBack)));
    }

    /** A stream that returns at most one byte per call, like a slow socket does. */
    private static final class OneByteAtATime extends InputStream {
        private final InputStream delegate;

        OneByteAtATime(InputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public int read() throws IOException {
            return delegate.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return delegate.read(b, off, Math.min(1, len));
        }
    }
}
