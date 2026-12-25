package com.castle.network;

import com.castle.broker.ApiVersionsHandler;
import com.castle.broker.BrokerState;
import com.castle.broker.CreateTopicsHandler;
import com.castle.broker.DelayedResponse;
import com.castle.broker.InitProducerIdHandler;
import com.castle.broker.MetadataHandler;
import com.castle.broker.ProduceHandler;
import com.castle.broker.ProduceReply;
import com.castle.protocol.Header;
import com.castle.protocol.SupportedApis;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Accepts connections and hands each one to a virtual thread.
 *
 * <p>Kafka has no handshake: a client connects, writes length-prefixed request frames, and
 * reads length-prefixed responses back. Each request is parsed, dispatched by api_key, and
 * answered with a length-prefixed response carrying the same correlation id.
 *
 * <p><b>Per-connection ordering.</b> One connection is handled by one thread, which reads a
 * request, computes the response, writes it, and only then reads the next request. Responses
 * therefore leave in exactly the order the requests arrived — the invariant pipelining
 * depends on, since a client matches responses to requests by position, not by header.
 *
 * <p><b>Graceful shutdown.</b> {@link #close()} stops the accept loop first, then gives the
 * active connections a bounded drain window to finish the request they are processing; a
 * connection that is merely idle between requests exits at its next checkpoint, and any
 * stragglers after the deadline are force-closed. A request already accepted is answered or
 * never started; nothing is answered with a truncated frame.
 */
public final class Server implements AutoCloseable {

    /** Version gate for dispatch: api_key → the advertised min/max window. */
    private static final Map<Short, SupportedApis.Api> ADVERTISED = SupportedApis.ALL.stream()
            .collect(java.util.stream.Collectors.toUnmodifiableMap(SupportedApis.Api::key, a -> a));

    /** How long {@link #close()} waits for in-flight requests before force-closing the rest. */
    static final long DRAIN_TIMEOUT_MS = 1000;

    private final BrokerState state;
    private final AtomicLong connectionCount = new AtomicLong();
    private final Set<Socket> activeConnections = ConcurrentHashMap.newKeySet();
    private volatile ServerSocket serverSocket;
    private volatile boolean shuttingDown;

    public Server(BrokerState state) {
        this.state = state;
    }

    public void run() throws IOException {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress(state.host(), state.port()), 128);
            this.serverSocket = socket;
            System.out.printf("bound to %s:%d%n", state.host(), state.port());

            while (!shuttingDown) {
                Socket client;
                try {
                    client = socket.accept();
                } catch (SocketException closedUnderUs) {
                    break;                      // close() closed the listener: normal shutdown
                }
                long id = connectionCount.incrementAndGet();
                Thread.ofVirtual()
                        .name("conn-" + id)
                        .start(() -> handle(id, client));
            }
        } finally {
            this.serverSocket = null;
        }
    }

    /**
     * Stops the accept loop, then drains: active connections finish the request they are
     * processing and close at their next checkpoint; after {@link #DRAIN_TIMEOUT_MS} any
     * stragglers are force-closed (their blocked reads fail, the handler exits).
     */
    @Override
    public void close() throws IOException {
        shuttingDown = true;
        ServerSocket socket = serverSocket;
        if (socket != null) {
            socket.close();
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DRAIN_TIMEOUT_MS);
        while (!activeConnections.isEmpty() && System.nanoTime() < deadline) {
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        for (Socket remaining : activeConnections) {
            remaining.close();
        }
    }

    private void handle(long connectionId, Socket socket) {
        activeConnections.add(socket);
        RequestLog.opened(connectionId, socket.getRemoteSocketAddress().toString());
        String closeReason = "client";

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
                    break;                          // clean hang-up: 0 bytes of the length prefix
                }
                if (RequestLog.HEXDUMP) {
                    HexDump.print(frame);
                }

                ByteBuffer buffer = ByteBuffer.wrap(frame);
                Header header = Header.parse(buffer);
                long start = System.nanoTime();

                Dispatch dispatch = dispatch(header, buffer);
                if (dispatch == null) {
                    closeReason = "bad request";
                    RequestLog.request(connectionId, header, frame.length, 0, start,
                            "no response: " + describeRejection(header));
                    break;
                }
                byte[] responseBody = switch (dispatch) {
                    case Dispatch.Answer answer -> answer.body();
                    case Dispatch.Silent silent -> null;
                    case Dispatch.Delayed delayed -> delayed.response().await();
                };
                if (responseBody == null) {
                    // acks=0: the request is accepted and has no response on the wire —
                    // the client reads nothing and sends its next request straight away.
                    RequestLog.request(connectionId, header, frame.length, 0, start,
                            "no response: acks=0");
                } else {
                    ResponseFrame.write(out, header.correlationId(), responseBody);
                    RequestLog.request(connectionId, header, frame.length,
                            responseBody.length, start, shuttingDown ? "shutdown" : null);
                }
                if (shuttingDown) {
                    closeReason = "shutdown after response";
                    break;                          // answer what was accepted, read nothing more
                }
            }

        } catch (IOException e) {
            closeReason = shuttingDown ? "shutdown (drained)" : "io error: " + e.getMessage();
        } finally {
            activeConnections.remove(socket);
            RequestLog.closed(connectionId, closeReason);
        }
    }

    private static String describeRejection(Header header) {
        return ADVERTISED.containsKey(header.apiKey())
                ? "api_version %d outside advertised window".formatted(header.apiVersion())
                : "api_key %d not spoken".formatted(header.apiKey());
    }

    /**
     * Routes by api_key. Returns {@code null} for the two cases Kafka closes the connection
     * on — an api_key the broker does not speak, and a version outside the advertised window
     * (both verified against the reference broker on 9093: it closes with no bytes, never
     * crash) — and never for ApiVersions: the handshake must answer every version, because
     * the client cannot negotiate until it gets a reply.
     *
     * <p>Most handlers answer synchronously with bytes. Produce is the first that can
     * answer three ways: a body, nothing at all (acks=0), or a delayed response whose
     * body is built later (acks=-1, once the batch is durable). The connection thread
     * waits for the delayed body with the request's own deadline, so ordering on this
     * connection is still one-request-one-answer.
     */
    private Dispatch dispatch(Header header, ByteBuffer body) {
        short apiKey = header.apiKey();
        short apiVersion = header.apiVersion();
        if (apiKey == 18) {
            return new Dispatch.Answer(ApiVersionsHandler.handle(apiVersion));
        }
        SupportedApis.Api api = ADVERTISED.get(apiKey);
        if (api == null || apiVersion < api.minVersion() || apiVersion > api.maxVersion()) {
            return null;
        }
        return switch (apiKey) {
            case 0 -> switch (ProduceHandler.handle(apiVersion, body, state)) {
                case ProduceReply.Answer answer -> new Dispatch.Answer(answer.body());
                case ProduceReply.Silent silent -> new Dispatch.Silent();
                case ProduceReply.Delayed delayed -> new Dispatch.Delayed(delayed.response());
            };
            case 3 -> new Dispatch.Answer(MetadataHandler.handle(apiVersion, body, state));
            case 19 -> new Dispatch.Answer(CreateTopicsHandler.handle(apiVersion, body, state));
            case 22 -> new Dispatch.Answer(InitProducerIdHandler.handle(apiVersion, body, state));
            default -> null;    // advertised but not implemented yet — the connection closes
        };
    }

    /** What a dispatched request produces: a body to write, nothing, or a body still pending. */
    private sealed interface Dispatch {

        /** Response bytes, ready now. */
        record Answer(byte[] body) implements Dispatch {
        }

        /** Accepted with no response on the wire (Produce acks=0). */
        record Silent() implements Dispatch {
        }

        /** A response the handler registered with the delayed-response mechanism. */
        record Delayed(DelayedResponse response) implements Dispatch {
        }
    }
}
