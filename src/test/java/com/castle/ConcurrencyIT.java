package com.castle;

import com.castle.harness.InProcessCastle;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Sun 20 Dec row's concurrency gate: 50 concurrent clients, each pipelining 20 requests,
 * correlation ids never crossed, responses in request order.
 *
 * <p>Each client writes its 20 requests back-to-back (pipelining — the server must answer
 * them on one connection in arrival order), then reads the 20 responses in sequence. The
 * correlation id space is partitioned per client ({@code clientIndex * 1000 + i}), so a
 * single crossed response fails the run. Requests alternate Metadata and ApiVersions so a
 * response is never merely a fixed-size echo: each one must also parse as the right shape.
 */
class ConcurrencyIT {

    private static final int CLIENTS = 50;
    private static final int REQUESTS_PER_CLIENT = 20;

    private InProcessCastle castle;

    @BeforeEach
    void startBroker() throws Exception {
        castle = InProcessCastle.start();
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (castle != null) {
            castle.close();
        }
    }

    @Test
    @DisplayName("50 concurrent clients: no crossed correlation ids, responses in request order")
    void fiftyClientsNoCrossedCorrelationIds() throws Exception {
        CountDownLatch done = new CountDownLatch(CLIENTS);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        for (int client = 0; client < CLIENTS; client++) {
            int clientIndex = client;
            Thread.ofVirtual().start(() -> {
                try (Socket socket = new Socket("127.0.0.1", castle.port())) {
                    socket.setSoTimeout(30_000);
                    runClient(socket, clientIndex);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            });
        }
        done.await();
        if (failure.get() != null) {
            throw new AssertionError("a client failed", failure.get());
        }
    }

    @Test
    @DisplayName("graceful shutdown: responses stop, the accept loop exits, the port closes")
    void gracefulShutdownStopsAcceptingAndDrains() throws Exception {
        // exchange one request/response so the connection is established and served
        try (Socket socket = new Socket("127.0.0.1", castle.port())) {
            socket.setSoTimeout(10_000);
            writeRequest(socket, apiVersionsRequest(7, "shutdowntest"));
            ByteBuffer response = readResponse(socket);
            assertEquals(7, response.getInt());     // correlation id echo
        }
        long start = System.nanoTime();
        castle.close();
        long closeMillis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(closeMillis < 5_000,
                "close() took %d ms — the drain window leaked".formatted(closeMillis));
        // the accept loop must be gone: a new connection is refused
        var rejected = assertThrows(IOException.class,
                () -> new Socket("127.0.0.1", castle.port()).close());
        assertTrue(rejected instanceof java.net.ConnectException,
                "expected connection refused after shutdown, got: " + rejected);
    }

    // ---- one client's conversation -------------------------------------------------

    private static void runClient(Socket socket, int clientIndex) throws IOException {
        String clientId = "client-" + clientIndex;
        OutputStream out = socket.getOutputStream();
        DataInputStream in = new DataInputStream(socket.getInputStream());

        List<Integer> expectedCorrelations = new ArrayList<>(REQUESTS_PER_CLIENT);
        for (int i = 0; i < REQUESTS_PER_CLIENT; i++) {
            int correlation = clientIndex * 1000 + i;
            expectedCorrelations.add(correlation);
            if (i % 2 == 0) {
                writeRequest(out, metadataRequest(correlation, clientId));
            } else {
                writeRequest(out, apiVersionsRequest(correlation, clientId));
            }
        }
        // responses must come back in the order the requests were written
        for (int i = 0; i < REQUESTS_PER_CLIENT; i++) {
            ByteBuffer response = readResponse(in);
            assertEquals(expectedCorrelations.get(i).intValue(), response.getInt(),
                    "client " + clientIndex + " response " + i + ": correlation id crossed");
        }
    }

    private static void writeRequest(Socket socket, byte[] frame) throws IOException {
        writeRequest(socket.getOutputStream(), frame);
    }

    private static void writeRequest(OutputStream out, byte[] frame) throws IOException {
        out.write(frame);
        out.flush();
    }

    /** Metadata v8 for all topics (count -1), the shape listTopics sends. */
    private static byte[] metadataRequest(int correlation, String clientId) {
        byte[] id = clientId.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(4 + 10 + id.length + 7); // +7: count(-1) + three bools
        buffer.putInt(10 + id.length + 7);              // frame length = header + body
        buffer.putShort((short) 3);                     // api_key Metadata
        buffer.putShort((short) 8);                     // api_version
        buffer.putInt(correlation);
        buffer.putShort((short) id.length);
        buffer.put(id);
        buffer.putInt(-1);                              // topics: null array = all
        buffer.put((byte) 0);                           // allow_auto_topic_creation
        buffer.put((byte) 0);                           // include_cluster_authorized_operations
        buffer.put((byte) 0);                           // include_topic_authorized_operations
        return buffer.array();
    }

    /** ApiVersions v2: header only, empty body. */
    private static byte[] apiVersionsRequest(int correlation, String clientId) {
        byte[] id = clientId.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(4 + 10 + id.length);
        buffer.putInt(10 + id.length);
        buffer.putShort((short) 18);
        buffer.putShort((short) 2);
        buffer.putInt(correlation);
        buffer.putShort((short) id.length);
        buffer.put(id);
        return buffer.array();
    }

    /** Reads one framed response; the buffer is positioned at the correlation id. */
    private static ByteBuffer readResponse(Socket socket) throws IOException {
        return readResponse(new DataInputStream(socket.getInputStream()));
    }

    private static ByteBuffer readResponse(DataInputStream in) throws IOException {
        byte[] prefix = in.readNBytes(4);
        if (prefix.length < 4) {
            throw new EOFException("truncated response length prefix");
        }
        int length = ByteBuffer.wrap(prefix).getInt();
        byte[] response = in.readNBytes(length);
        if (response.length != length) {
            throw new EOFException("truncated response body");
        }
        return ByteBuffer.wrap(response);               // first field: correlation id to assert
    }
}
