package com.castle.network;

import com.castle.protocol.Header;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Accepts connections and hands each one to a virtual thread.
 *
 * <p>Kafka has no handshake: a client connects, writes length-prefixed request frames, and
 * reads length-prefixed responses back. So the whole job here is "read a frame, show me what's
 * in it" — until the handlers exist in week 2.
 */
public final class Server {

    private final String host;
    private final int port;
    private final AtomicLong connectionCount = new AtomicLong();

    public Server(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void run() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket()) {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(host, port), 128);
            System.out.printf("bound to %s:%d%n", host, port);

            while (true) {
                Socket socket = serverSocket.accept();
                long id = connectionCount.incrementAndGet();
                Thread.ofVirtual()
                        .name("conn-" + id)
                        .start(() -> handle(id, socket));
            }
        }
    }

    private void handle(long connectionId, Socket socket) {
        String peer = socket.getRemoteSocketAddress().toString();
        System.out.printf("%n[conn %d] connected from %s%n", connectionId, peer);

        try (socket;
             DataInputStream in = new DataInputStream(socket.getInputStream())) {

            while (true) {
                byte[] frame;
                try {
                    frame = RequestFrame.read(in);
                } catch (EOFException eof) {
                    break;
                }
                if (frame == null) {
                    break;
                }

                System.out.printf("[conn %d] frame: %d bytes%n", connectionId, frame.length);
                HexDump.print(frame);

                Header header = Header.parse(ByteBuffer.wrap(frame));
                System.out.printf("[conn %d] header: %s%n", connectionId, header.describe());
            }

        } catch (IOException e) {
            System.out.printf("[conn %d] error: %s%n", connectionId, e.getMessage());
        } finally {
            System.out.printf("[conn %d] closed%n", connectionId);
        }
    }

    /** Exposed for tests: read one frame from an arbitrary stream. */
    static byte[] readFrameFrom(InputStream in) throws IOException {
        return RequestFrame.read(new DataInputStream(in));
    }
}
