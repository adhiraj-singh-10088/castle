package com.castle.network;

import com.castle.protocol.ByteWriter;
import com.castle.protocol.Header;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Reads and writes Kafka's length-prefixed frames.
 *
 * <p>Every Kafka request on the wire is: <b>int32 length</b>, then exactly that many bytes of
 * request. No delimiter, no handshake, no terminator. The length is the only thing that tells
 * you where one request ends and the next begins — which is why it is called framing.
 *
 * <p>{@link #read} is the server side; {@link #encode} builds the request side, used by the
 * internal follower fetcher (a replica sends the same Fetch request a consumer sends).
 */
public final class RequestFrame {

    private RequestFrame() {
    }

    /**
     * Builds one complete request frame: the int32 length prefix, the v1 request header
     * (from the same {@link Header} record the server parses) and the api-specific body.
     */
    public static byte[] encode(Header header, byte[] body) {
        ByteWriter headerWriter = new ByteWriter(16);
        header.writeTo(headerWriter);
        byte[] headerBytes = headerWriter.toByteArray();
        ByteBuffer frame = ByteBuffer.allocate(4 + headerBytes.length + body.length);
        frame.putInt(headerBytes.length + body.length);
        frame.put(headerBytes);
        frame.put(body);
        return frame.array();
    }

    public static byte[] read(DataInputStream in) throws IOException{
        byte[] prefix = in.readNBytes(4);
        if (prefix.length == 0) {
            return null;
        }
        if (prefix.length < 4) {
            throw new EOFException("Length bytes not received!");
        }

        int length = ByteBuffer.wrap(prefix).getInt();
        
        if (length < 0 || length > 100*1024*1024 ){
            throw new IOException("Invalid message length!");
        }

        byte[] body = in.readNBytes(length);

        if (body.length != length) {
            throw new EOFException("All body bytes not received!");
        }

        return body;
        }
}
