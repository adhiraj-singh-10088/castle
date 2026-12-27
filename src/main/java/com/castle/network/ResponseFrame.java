package com.castle.network;

import com.castle.protocol.ChannelWrites;
import com.castle.protocol.ResponseBody;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;

/**
 * Writes one Kafka response: a length prefix, the response header, then the body.
 *
 * <pre>
 *   length          int32    = bytes of header + body, not counting these four
 *   correlation_id  int32    response header v0 — echoes the request's correlation_id
 *   body            ...      the API-specific response
 * </pre>
 *
 * <p>The response header is v0 (just the correlation id) because every API castle advertises is
 * negotiated below its first flexible version. The client matches responses to requests by the
 * correlation id, so echoing the wrong one breaks pipelining.
 *
 * <p>Writing goes to a channel rather than an {@code OutputStream} so the body's file parts can
 * be sent through {@link java.nio.channels.FileChannel#transferTo} — the fetch path's
 * zero-copy send. The frame header itself is a small heap buffer.
 */
public final class ResponseFrame {

    private ResponseFrame() {
    }

    public static void write(WritableByteChannel out, int correlationId, ResponseBody body) throws IOException {
        ByteBuffer frame = ByteBuffer.allocate(8);
        frame.putInt(4 + body.size());
        frame.putInt(correlationId);
        frame.flip();
        ChannelWrites.fully(out, frame);
        body.writeTo(out);
    }
}
