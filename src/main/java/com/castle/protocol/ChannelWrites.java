package com.castle.protocol;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;

/**
 * Blocking-channel write helper: a socket write may be partial, so loop to empty.
 * Shared by {@link ResponseBody} (byte parts) and
 * {@link com.castle.network.ResponseFrame} (the frame header) — the one copy of the
 * full-write loop.
 */
public final class ChannelWrites {

    private ChannelWrites() {
    }

    /** Writes {@code buffer} to {@code out}, looping until every remaining byte is out. */
    public static void fully(WritableByteChannel out, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            out.write(buffer);
        }
    }
}
