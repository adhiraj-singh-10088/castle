package com.castle.network;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;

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
 */
public final class ResponseFrame {

    private ResponseFrame() {
    }

    public static void write(OutputStream out, int correlationId, byte[] body) throws IOException {
        ByteBuffer frame = ByteBuffer.allocate(4 + 4 + body.length);
        frame.putInt(4 + body.length);
        frame.putInt(correlationId);
        frame.put(body);
        out.write(frame.array());
        out.flush();
    }
}
