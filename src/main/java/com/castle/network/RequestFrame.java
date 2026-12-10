package com.castle.network;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Reads Kafka's length-prefixed frames off a stream.
 *
 * <p>Every Kafka request on the wire is: <b>int32 length</b>, then exactly that many bytes of
 * request. No delimiter, no handshake, no terminator. The length is the only thing that tells
 * you where one request ends and the next begins — which is why it is called framing.
 */
public final class RequestFrame {

    private RequestFrame() {}
    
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
