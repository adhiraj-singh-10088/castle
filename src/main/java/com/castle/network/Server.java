package com.castle.network;

import com.castle.broker.ApiVersionsHandler;
import com.castle.broker.BrokerState;
import com.castle.broker.CreateTopicsHandler;
import com.castle.broker.DelayedResponse;
import com.castle.broker.DescribeGroupsHandler;
import com.castle.broker.FetchHandler;
import com.castle.broker.FetchReply;
import com.castle.broker.FindCoordinatorHandler;
import com.castle.broker.HeartbeatHandler;
import com.castle.broker.InitProducerIdHandler;
import com.castle.broker.JoinGroupHandler;
import com.castle.broker.JoinGroupReply;
import com.castle.broker.LeaveGroupHandler;
import com.castle.broker.ListOffsetsHandler;
import com.castle.broker.MetadataHandler;
import com.castle.broker.OffsetCommitHandler;
import com.castle.broker.OffsetFetchHandler;
import com.castle.broker.ProduceHandler;
import com.castle.broker.ProduceReply;
import com.castle.broker.SyncGroupHandler;
import com.castle.broker.SyncGroupReply;
import com.castle.protocol.Header;
import com.castle.protocol.ResponseBody;
import com.castle.protocol.SupportedApis;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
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
 * <p><b>Why channels, not streams.</b> Connections are blocking {@link SocketChannel}s so a
 * Fetch response can send the record bytes with {@link java.nio.channels.FileChannel#transferTo}
 * — on Linux {@code sendfile(2)} — instead of copying them through the JVM heap. The request
 * side reads through {@link Channels#newInputStream}, so the framing code is unchanged.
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
    private final Set<SocketChannel> activeConnections = ConcurrentHashMap.newKeySet();
    private volatile ServerSocketChannel serverSocket;
    private volatile boolean shuttingDown;

    public Server(BrokerState state) {
        this.state = state;
    }

    public void run() throws IOException {
        try (ServerSocketChannel listener = ServerSocketChannel.open()) {
            listener.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            listener.bind(new InetSocketAddress(state.host(), state.port()), 128);
            this.serverSocket = listener;
            System.out.printf("bound to %s:%d%n", state.host(), state.port());

            while (!shuttingDown) {
                SocketChannel client;
                try {
                    client = listener.accept();
                } catch (ClosedChannelException closedUnderUs) {
                    break;                      // close() closed the listener: normal shutdown
                }
                client.setOption(StandardSocketOptions.TCP_NODELAY, true);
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
        ServerSocketChannel listener = serverSocket;
        if (listener != null) {
            listener.close();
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
        for (SocketChannel remaining : activeConnections) {
            remaining.close();
        }
    }

    private void handle(long connectionId, SocketChannel socket) {
        activeConnections.add(socket);
        RequestLog.opened(connectionId, socket.socket().getRemoteSocketAddress().toString());
        String closeReason = "client";

        try (socket;
             DataInputStream in = new DataInputStream(Channels.newInputStream(socket))) {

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

                Dispatch dispatch = dispatch(header, buffer, socket);
                if (dispatch == null) {
                    closeReason = "bad request";
                    RequestLog.request(connectionId, header, frame.length, 0, start,
                            "no response: " + describeRejection(header));
                    break;
                }
                ResponseBody responseBody = switch (dispatch) {
                    case Dispatch.Answer answer -> answer.body();
                    case Dispatch.Silent silent -> null;
                    case Dispatch.Delayed delayed -> delayed.response().await();
                };
                if (responseBody == null) {
                    // acks=0: the request is accepted and has no response on the wire — the
                    // client reads nothing and sends its next request straight away.
                    RequestLog.request(connectionId, header, frame.length, 0, start,
                            "no response: acks=0");
                } else {
                    ResponseFrame.write(socket, header.correlationId(), responseBody);
                    RequestLog.request(connectionId, header, frame.length,
                            responseBody.size(), start, shuttingDown ? "shutdown" : null);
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
        SupportedApis.Api api = ADVERTISED.get(header.apiKey());
        if (api == null) {
            return "api_key %d not spoken".formatted(header.apiKey());
        }
        if (header.apiVersion() < api.minVersion() || header.apiVersion() > api.maxVersion()) {
            return "api_version %d outside advertised window".formatted(header.apiVersion());
        }
        return "api_key %d advertised but not implemented yet".formatted(header.apiKey());
    }

    /**
     * Routes by api_key. Returns {@code null} for the two cases Kafka closes the connection
     * on — an api_key the broker does not speak, and a version outside the advertised window
     * (both verified against the reference broker on 9093: it closes with no bytes, never
     * crash) — and never for ApiVersions: the handshake must answer every version, because
     * the client cannot negotiate until it gets a reply.
     *
     * <p>Produce answers three ways (body, nothing for acks=0, delayed for acks=all).
     * Fetch answers two (body now, or delayed while min_bytes/max_wait_ms wait for data).
     * JoinGroup and SyncGroup answer the same two ways (body now, or delayed while the
     * group rebalance / the leader's assignment arrives). ListOffsets and the admin
     * handlers answer synchronously. Every answer's body is a {@link ResponseBody} so
     * the fetch path can carry file slices straight to the socket.
     */
    private Dispatch dispatch(Header header, ByteBuffer body, SocketChannel socket) {
        short apiKey = header.apiKey();
        short apiVersion = header.apiVersion();
        if (apiKey == 18) {
            return new Dispatch.Answer(ResponseBody.of(ApiVersionsHandler.handle(apiVersion)));
        }
        SupportedApis.Api api = ADVERTISED.get(apiKey);
        if (api == null || apiVersion < api.minVersion() || apiVersion > api.maxVersion()) {
            return null;
        }
        return switch (apiKey) {
            case 0 -> switch (ProduceHandler.handle(apiVersion, body, state)) {
                case ProduceReply.Answer answer -> new Dispatch.Answer(ResponseBody.of(answer.body()));
                case ProduceReply.Silent silent -> new Dispatch.Silent();
                case ProduceReply.Delayed delayed -> new Dispatch.Delayed(delayed.response());
            };
            case 1 -> switch (FetchHandler.handle(apiVersion, body, state)) {
                case FetchReply.Answer answer -> new Dispatch.Answer(answer.body());
                case FetchReply.Delayed delayed -> new Dispatch.Delayed(delayed.response());
            };
            case 2 -> new Dispatch.Answer(ResponseBody.of(ListOffsetsHandler.handle(apiVersion, body, state)));
            case 3 -> new Dispatch.Answer(ResponseBody.of(MetadataHandler.handle(apiVersion, body, state)));
            case 8 -> new Dispatch.Answer(ResponseBody.of(OffsetCommitHandler.handle(apiVersion, body, state)));
            case 9 -> new Dispatch.Answer(ResponseBody.of(OffsetFetchHandler.handle(apiVersion, body, state)));
            case 10 -> new Dispatch.Answer(ResponseBody.of(FindCoordinatorHandler.handle(apiVersion, body, state)));
            case 11 -> switch (JoinGroupHandler.handle(apiVersion, body, state,
                    header.clientId(), clientHost(socket))) {
                case JoinGroupReply.Answer answer -> new Dispatch.Answer(answer.body());
                case JoinGroupReply.Delayed delayed -> new Dispatch.Delayed(delayed.response());
            };
            case 12 -> new Dispatch.Answer(ResponseBody.of(HeartbeatHandler.handle(apiVersion, body, state)));
            case 13 -> new Dispatch.Answer(ResponseBody.of(LeaveGroupHandler.handle(apiVersion, body, state)));
            case 14 -> switch (SyncGroupHandler.handle(apiVersion, body, state)) {
                case SyncGroupReply.Answer answer -> new Dispatch.Answer(answer.body());
                case SyncGroupReply.Delayed delayed -> new Dispatch.Delayed(delayed.response());
            };
            case 15 -> new Dispatch.Answer(ResponseBody.of(DescribeGroupsHandler.handle(apiVersion, body, state)));
            case 19 -> new Dispatch.Answer(ResponseBody.of(CreateTopicsHandler.handle(apiVersion, body, state)));
            case 22 -> new Dispatch.Answer(ResponseBody.of(InitProducerIdHandler.handle(apiVersion, body, state)));
            default -> null;    // advertised but not implemented yet — the connection closes
        };
    }

    /**
     * The peer's address in the form Kafka reports as DescribeGroups' client_host:
     * {@code InetAddress.toString()} — "/127.0.0.1" for a loopback client.
     */
    private static String clientHost(SocketChannel socket) {
        java.net.InetAddress address = socket.socket().getInetAddress();
        return address == null ? "" : address.toString();
    }

    /** What a dispatched request produces: a body to write, nothing, or a body still pending. */
    private sealed interface Dispatch {

        /** Response bytes, ready now. */
        record Answer(ResponseBody body) implements Dispatch {
        }

        /** Accepted with no response on the wire (Produce acks=0). */
        record Silent() implements Dispatch {
        }

        /** A response the handler registered with the delayed-response mechanism. */
        record Delayed(DelayedResponse response) implements Dispatch {
        }
    }
}
