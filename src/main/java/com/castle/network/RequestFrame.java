package com.castle.network;

/**
 * Reads Kafka's length-prefixed frames off a stream.
 *
 * <p>Every Kafka request on the wire is: <b>int32 length</b>, then exactly that many bytes of
 * request. No delimiter, no handshake, no terminator. The length is the only thing that tells
 * you where one request ends and the next begins — which is why it is called framing.
 */
public final class RequestFrame {

    private RequestFrame() {
    }

    /**
     * Reads one frame and returns its body (the length prefix is consumed, not returned).
     *
     * <p>TODO — this is yours to write. The contract, in order:
     * <ol>
     *   <li>Read a 4-byte big-endian signed int. That is the body length, in bytes.</li>
     *   <li>Read exactly that many bytes. A single {@code read()} may return fewer than you
     *       asked for; the frame is not complete until every byte has arrived.</li>
     *   <li>If the stream ends cleanly <em>before any byte of the length prefix</em>, return
     *       {@code null} — that's a client hanging up, not an error.</li>
     *   <li>If the stream ends in the middle of a prefix or a body, throw
     *       {@link java.io.EOFException}. A half-frame is a real failure and must not be
     *       silently swallowed.</li>
     * </ol>
     *
     * <p>Sanity check: a negative or absurd length (&gt; 100 MB) is a corrupt stream, not a
     * message. Throw {@link java.io.IOException} for those.
     *
     * @return the frame body, or {@code null} on a clean end of stream
     */
    public static byte[] read(java.io.DataInputStream in) throws java.io.IOException {
        throw new UnsupportedOperationException("TODO: read the 4-byte length, then exactly that many bytes");
    }
}
