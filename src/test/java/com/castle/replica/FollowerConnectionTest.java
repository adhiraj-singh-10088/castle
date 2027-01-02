package com.castle.replica;

import com.castle.broker.ClusterTopology;
import com.castle.network.RequestFrame;
import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.Header;
import com.castle.record.TestBatches;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The follower's side of the Fetch wire: the request frame the fetcher sends (Fetch v11
 * with replica_id set, fields in schema order) and the response parser, against a
 * scripted socket that plays the leader.
 *
 * <p>Run with: {@code mvn -q -Dtest=FollowerConnectionTest test}
 */
class FollowerConnectionTest {

    private static byte[] responseFrame(int correlationId, byte[] body) {
        ByteBuffer frame = ByteBuffer.allocate(8 + body.length);
        frame.putInt(4 + body.length);
        frame.putInt(correlationId);
        frame.put(body);
        return frame.array();
    }

    @Test
    @DisplayName("fetch sends Fetch v11 with replica_id set and the partitions in schema order")
    void fetchSendsReplicaFetch() throws Exception {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            CompletableFuture<Header> seenHeader = new CompletableFuture<>();
            CompletableFuture<byte[]> seenBody = new CompletableFuture<>();
            Thread.ofVirtual().start(() -> {
                try (Socket socket = listener.accept()) {
                    byte[] frame = RequestFrame.read(new DataInputStream(socket.getInputStream()));
                    ByteBuffer buffer = ByteBuffer.wrap(frame);
                    Header header = Header.parse(buffer);
                    byte[] body = new byte[buffer.remaining()];
                    buffer.get(body);
                    seenHeader.complete(header);
                    seenBody.complete(body);

                    ByteWriter response = new ByteWriter(16);
                    response.int32(0).int16(0).int32(0).int32(0);   // throttle, error, session, 0 topics
                    socket.getOutputStream().write(responseFrame(header.correlationId(), response.toByteArray()));
                    socket.getOutputStream().flush();
                } catch (IOException ignored) {
                    // the test assertion below fails if the request never arrives
                }
            });

            ClusterTopology.Node leader = new ClusterTopology.Node(1, "127.0.0.1", listener.getLocalPort());
            try (FollowerConnection connection = FollowerConnection.connect(leader)) {
                List<FollowerConnection.Data> data = connection.fetch(7, 500, 4096, List.of(
                        new FollowerConnection.Request("repl", 0, 10, 1024),
                        new FollowerConnection.Request("repl", 1, 20, 2048)));
                assertEquals(List.of(), data, "a response with no topics means nothing new");
            }

            Header header = seenHeader.get(5, TimeUnit.SECONDS);
            assertEquals((short) 1, header.apiKey());
            assertEquals((short) 11, header.apiVersion());
            assertEquals("castle-follower-7", header.clientId());

            ByteReader r = new ByteReader(ByteBuffer.wrap(seenBody.get(5, TimeUnit.SECONDS)));
            assertEquals(7, r.int32(), "replica_id — the broker id of the follower");
            assertEquals(500, r.int32(), "max_wait_ms");
            assertEquals(1, r.int32(), "min_bytes");
            assertEquals(4096, r.int32(), "max_bytes");
            assertEquals(0, r.int8(), "isolation_level");
            assertEquals(0, r.int32(), "session_id");
            assertEquals(0, r.int32(), "session_epoch");
            assertEquals(1, r.arrayCount());
            assertEquals("repl", r.string());
            assertEquals(2, r.arrayCount());
            // partition 0: index, current_leader_epoch, fetch_offset, log_start_offset, partition_max_bytes
            assertEquals(0, r.int32());
            assertEquals(-1, r.int32());
            assertEquals(10L, r.int64());
            assertEquals(-1L, r.int64());
            assertEquals(1024, r.int32());
            // partition 1
            assertEquals(1, r.int32());
            assertEquals(-1, r.int32());
            assertEquals(20L, r.int64());
            assertEquals(-1L, r.int64());
            assertEquals(2048, r.int32());
            assertEquals(0, r.arrayCount(), "forgotten_topics_data: none");
            assertEquals("", r.string(), "rack_id");
            assertEquals(0, r.remaining());
        }
    }

    @Test
    @DisplayName("parseFetchResponse reads the v11 partition shape and skips aborted-transaction entries")
    void parseFetchResponse() throws IOException {
        byte[] batch = TestBatches.batch(0, 1_780_000_000_000L, "a", "b", "c");
        ByteWriter w = new ByteWriter(128);
        w.int32(0).int16(0).int32(0);                       // throttle, top-level error, session
        w.int32(1).string("repl").int32(1);
        w.int32(0).int16(0);                                // partition index, error
        w.int64(3).int64(3).int64(0);                       // hw, lso, log_start_offset
        w.int32(1).int64(99L).int64(1L);                    // aborted_transactions: one entry
        w.int32(-1);                                        // preferred_read_replica
        w.int32(batch.length).raw(batch);                   // records

        List<FollowerConnection.Data> parsed =
                FollowerConnection.parseFetchResponse(w.toByteArray());
        assertEquals(1, parsed.size());
        FollowerConnection.Data data = parsed.get(0);
        assertEquals("repl", data.topic());
        assertEquals(0, data.partition());
        assertEquals(0, data.error());
        assertEquals(3L, data.highWatermark());
        assertEquals(0L, data.logStartOffset());
        assertArrayEquals(batch, data.records());

        // null records (-1) and a null aborted list (-1) parse as empty
        ByteWriter empty = new ByteWriter(64);
        empty.int32(0).int16(0).int32(0).int32(1).string("repl").int32(1);
        empty.int32(0).int16(6).int64(-1).int64(-1).int64(-1).int32(-1).int32(-1).int32(-1);
        List<FollowerConnection.Data> error = FollowerConnection.parseFetchResponse(empty.toByteArray());
        assertEquals(6, error.get(0).error());
        assertEquals(0, error.get(0).records().length);
    }

    @Test
    @DisplayName("a records length that runs past the response or a trailing byte is rejected")
    void malformedResponseRejected() {
        ByteWriter truncated = new ByteWriter(64);
        truncated.int32(0).int16(0).int32(0).int32(1).string("repl").int32(1);
        truncated.int32(0).int16(0).int64(3).int64(3).int64(0).int32(-1).int32(-1).int32(999);
        assertThrows(IOException.class, () -> FollowerConnection.parseFetchResponse(truncated.toByteArray()));

        ByteWriter trailing = new ByteWriter(64);
        trailing.int32(0).int16(0).int32(0).int32(0).int8(1);
        assertThrows(IOException.class, () -> FollowerConnection.parseFetchResponse(trailing.toByteArray()));
    }
}
