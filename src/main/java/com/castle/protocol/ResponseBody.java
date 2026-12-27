package com.castle.protocol;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.List;

/**
 * A response body as an ordered sequence of parts: byte chunks produced by
 * {@link ByteWriter}, plus optional file regions sent straight from the log file.
 *
 * <p>Every response starts as bytes — the fixed fields each handler encodes. Fetch
 * is the one response whose payload is large: the record batches already sit in
 * segment files, so the handler appends them as {@link FilePart}s instead of copying
 * them into a heap array. {@link #writeTo(WritableByteChannel)} writes the bytes and
 * hands each file part to {@link FileChannel#transferTo}, which on Linux becomes
 * {@code sendfile(2)}: the kernel copies file pages to the socket without the data
 * crossing the JVM heap.
 *
 * <p>The channel write needs a real channel — {@code Server} runs its connections on
 * {@code SocketChannel}s for exactly this reason. The same type still works for a
 * pure-bytes body, so every other handler stays unchanged behind
 * {@link #of(byte[])}.
 */
public final class ResponseBody {

    /** One piece of a response body, in wire order. */
    public sealed interface Part permits BytesPart, FilePart {
    }

    /** A heap byte chunk — the result of {@code ByteWriter.toByteArray()}. */
    public record BytesPart(byte[] bytes) implements Part {
    }

    /** A region of a log file to send without copying: channel, start position, length. */
    public record FilePart(FileChannel channel, long position, long length) implements Part {
    }

    private final List<Part> parts = new ArrayList<>();
    private int size;

    private ResponseBody() {
    }

    public static ResponseBody empty() {
        return new ResponseBody();
    }

    /** A body that is one complete byte array — every non-Fetch handler's response. */
    public static ResponseBody of(byte[] bytes) {
        return new ResponseBody().bytes(bytes);
    }

    /** Appends a byte chunk (empty chunks are ignored). */
    public ResponseBody bytes(byte[] bytes) {
        if (bytes.length == 0) {
            return this;
        }
        if ((long) size + bytes.length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("response body exceeds the int32 frame limit");
        }
        parts.add(new BytesPart(bytes));
        size += bytes.length;
        return this;
    }

    /**
     * Appends a file region — sent by {@link FileChannel#transferTo}, not copied.
     * The caller guarantees the channel stays open and holds these bytes until the
     * response is written (castle's partition logs stay open for the broker's life).
     */
    public ResponseBody file(FileChannel channel, long position, long length) {
        if (length == 0) {
            return this;
        }
        if ((long) size + length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("response body exceeds the int32 frame limit");
        }
        parts.add(new FilePart(channel, position, length));
        size += (int) length;
        return this;
    }

    /** Bytes this body occupies on the wire (the frame header is added by ResponseFrame). */
    public int size() {
        return size;
    }

    /** Writes every part in order to {@code out}; file parts go through transferTo. */
    public void writeTo(WritableByteChannel out) throws IOException {
        for (Part part : parts) {
            switch (part) {
                case BytesPart bytesPart -> ChannelWrites.fully(out, ByteBuffer.wrap(bytesPart.bytes()));
                case FilePart filePart -> transferFully(filePart, out);
            }
        }
    }

    /**
     * Copies a file part to the target via {@link FileChannel#transferTo}. transferTo
     * may move fewer bytes than asked (a short write on the socket, EOF, etc.), so
     * the loop advances position until the whole region is out. A zero-length
     * transfer before the region is exhausted would otherwise spin forever, so it is
     * reported as an I/O failure.
     */
    private static void transferFully(FilePart part, WritableByteChannel out) throws IOException {
        long position = part.position();
        long remaining = part.length();
        while (remaining > 0) {
            long transferred = part.channel().transferTo(position, remaining, out);
            if (transferred <= 0) {
                throw new IOException("zero-copy transfer stalled at file position " + position
                        + " with " + remaining + " bytes left");
            }
            position += transferred;
            remaining -= transferred;
        }
    }

    /**
     * The body as one byte array — reads file parts into memory, so this is for
     * tests and small tooling only; the network path never calls it.
     */
    public byte[] toByteArray() throws IOException {
        byte[] all = new byte[size];
        int offset = 0;
        for (Part part : parts) {
            switch (part) {
                case BytesPart bytesPart -> {
                    System.arraycopy(bytesPart.bytes(), 0, all, offset, bytesPart.bytes().length);
                    offset += bytesPart.bytes().length;
                }
                case FilePart filePart -> {
                    ByteBuffer buffer = ByteBuffer.wrap(all, offset, (int) filePart.length());
                    long at = filePart.position();
                    while (buffer.hasRemaining()) {
                        int read = filePart.channel().read(buffer, at);
                        if (read < 0) {
                            throw new IOException("file part ended early at position " + at);
                        }
                        at += read;
                    }
                    offset += (int) filePart.length();
                }
            }
        }
        return all;
    }
}
