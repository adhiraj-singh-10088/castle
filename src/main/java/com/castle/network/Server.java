package com.castle.network;

import com.castle.broker.ApiVersionsHandler;
import com.castle.broker.BrokerState;
import com.castle.broker.CreateTopicsHandler;
import com.castle.broker.MetadataHandler;
import com.castle.protocol.Header;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Accepts connections and hands each one to a virtual thread.
 *
 * <p>Kafka has no handshake: a client connects, writes length-prefixed request frames, and
 * reads length-prefixed responses back. Each request is parsed, dispatched by api_key, and
 * answered with a length-prefixed response carrying the same correlation id.
 */
public final class Server implements AutoCloseable {

    private final BrokerState state;
    private final AtomicLong connectionCount = new AtomicLong();
    private volatile ServerSocket serverSocket;

    public Server(BrokerState state) {
        this.state = state;
    }

    public void run() throws IOException {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress(state.host(), state.port()), 128);
            this.serverSocket = socket;
            System.out.printf("bound to %s:%d%n", state.host(), state.port());

            while (true) {
                Socket client = socket.accept();
                long id = connectionCount.incrementAndGet();
                Thread.ofVirtual()
                        .name("conn-" + id)
                        .start(() -> handle(id, client));
            }
        }
    }

    /** Stops the accept loop; used by tests to shut a server down. */
    @Override
    public void close() throws IOException {
        ServerSocket socket = serverSocket;
        if (socket != null) {
            socket.close();
        }
    }

    private void handle(long connectionId, Socket socket) {
        String peer = socket.getRemoteSocketAddress().toString();
        System.out.printf("%n[conn %d] connected from %s%n", connectionId, peer);

        try (socket;
             DataInputStream in = new DataInputStream(socket.getInputStream());
             OutputStream out = socket.getOutputStream()) {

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

                ByteBuffer buffer = ByteBuffer.wrap(frame);
                Header header = Header.parse(buffer);
                System.out.printf("[conn %d] header: %s%n", connectionId, header.describe());

                byte[] response = dispatch(header, buffer);
                if (response == null) {
                    System.out.printf("[conn %d] api_key %d is not supported — closing%n",
                            connectionId, header.apiKey());
                    break;
                }
                ResponseFrame.write(out, header.correlationId(), response);
                System.out.printf("[conn %d] response: %d body bytes%n", connectionId, response.length);
            }

        } catch (IOException e) {
            System.out.printf("[conn %d] error: %s%n", connectionId, e.getMessage());
        } finally {
            System.out.printf("[conn %d] closed%n", connectionId);
        }
    }

    /** Routes by api_key. Returns null when the key is one this broker does not speak. */
    private byte[] dispatch(Header header, ByteBuffer body) {
        return switch (header.apiKey()) {
            case 3 -> MetadataHandler.handle(header.apiVersion(), body, state);
            case 18 -> ApiVersionsHandler.handle(header.apiVersion());
            case 19 -> CreateTopicsHandler.handle(header.apiVersion(), body, state);
            default -> null;
        };
    }

    /** Exposed for tests: read one frame from an arbitrary stream. */
    static byte[] readFrameFrom(InputStream in) throws IOException {
        return RequestFrame.read(new DataInputStream(in));
    }
}
