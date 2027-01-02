package com.castle.replica;

import com.castle.broker.ClusterTopology;
import com.castle.network.RequestFrame;
import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ChannelWrites;
import com.castle.protocol.Header;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The follower's connection to one leader: builds a Fetch v11 request with
 * {@code replica_id} set to the follower's broker id, writes the frame, reads the
 * response and parses it.
 *
 * <p>This is the other side of {@code FetchHandler} — the broker speaking the Fetch
 * API as a client. Same wire, same header, same body layout as a consumer's fetch;
 * the one field that says "this is a replica" is {@code replica_id}.
 *
 * <p>The response parser is written against Fetch v11's schema in field order:
 * throttle_time_ms, top-level error_code, session_id, topics[] → partitions[]: index,
 * error_code, high_watermark, last_stable_offset, log_start_offset, aborted_transactions,
 * preferred_read_replica, records (int32 length + raw batch bytes).
 */
final class FollowerConnection implements AutoCloseable {

    /** The Fetch api_key and the version castle advertises the top of (v4–11). */
    static final short FETCH_API_KEY = 1;
    static final short FETCH_VERSION = 11;

    /** One partition the follower asks for: its local log end offset and a byte cap. */
    record Request(String topic, int partition, long fetchOffset, int maxBytes) {
    }

    /** One partition of the response: error code, the leader's offsets, raw batch bytes. */
    record Data(String topic, int partition, int error, long highWatermark, long logStartOffset,
            byte[] records) {
    }

    private final ClusterTopology.Node leader;
    private final SocketChannel channel;
    private final DataInputStream in;
    private int nextCorrelationId = 1;

    private FollowerConnection(ClusterTopology.Node leader, SocketChannel channel) {
        this.leader = leader;
        this.channel = channel;
        this.in = new DataInputStream(Channels.newInputStream(channel));
    }

    /** Opens a blocking connection to the leader; a failed connect closes the socket. */
    static FollowerConnection connect(ClusterTopology.Node leader) throws IOException {
        SocketChannel channel = SocketChannel.open();
        try {
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            channel.connect(new InetSocketAddress(leader.host(), leader.port()));
            return new FollowerConnection(leader, channel);
        } catch (IOException failed) {
            channel.close();
            throw failed;
        }
    }

    ClusterTopology.Node leader() {
        return leader;
    }

    /**
     * One Fetch round trip: ask for every partition in {@code requests} with
     * {@code replicaId} as this broker's node id and return what the leader sent.
     * {@code maxWaitMs} lets the leader's delayed fetch hold the connection until a
     * record lands (min_bytes is 1), so the follower wakes on the append, not on a timer.
     */
    List<Data> fetch(int replicaId, int maxWaitMs, int maxBytes, List<Request> requests) throws IOException {
        int correlationId = nextCorrelationId++;
        byte[] body = fetchRequestBody(replicaId, maxWaitMs, maxBytes, requests);
        Header header = new Header(FETCH_API_KEY, FETCH_VERSION, correlationId,
                "castle-follower-" + replicaId);
        ChannelWrites.fully(channel, ByteBuffer.wrap(RequestFrame.encode(header, body)));
        return parseFetchResponse(readResponse(correlationId));
    }

    /**
     * The Fetch v11 request body in schema order. min_bytes is 1: return as soon as a
     * record exists, otherwise wait up to max_wait_ms. sessions are out of scope
     * (session_id 0 is "no session"), isolation_level 0 is read_uncommitted.
     */
    static byte[] fetchRequestBody(int replicaId, int maxWaitMs, int maxBytes, List<Request> requests) {
        ByteWriter w = new ByteWriter(64);
        w.int32(replicaId);
        w.int32(maxWaitMs);
        w.int32(1);                                     // min_bytes: one record is enough
        w.int32(maxBytes);
        w.int8(0);                                      // isolation_level: read_uncommitted
        w.int32(0);                                     // session_id: sessionless
        w.int32(0);                                     // session_epoch
        Map<String, List<Request>> byTopic = new LinkedHashMap<>();
        for (Request request : requests) {
            byTopic.computeIfAbsent(request.topic(), t -> new ArrayList<>()).add(request);
        }
        w.int32(byTopic.size());
        for (Map.Entry<String, List<Request>> entry : byTopic.entrySet()) {
            w.string(entry.getKey());
            w.int32(entry.getValue().size());
            for (Request request : entry.getValue()) {
                w.int32(request.partition());
                w.int32(-1);                            // current_leader_epoch: one epoch in castle
                w.int64(request.fetchOffset());
                w.int64(-1);                            // log_start_offset: replica-only hint
                w.int32(request.maxBytes());
            }
        }
        w.int32(0);                                     // forgotten_topics_data: none
        w.string("");                                   // rack_id
        return w.toByteArray();
    }

    /** Reads one length-prefixed response frame and checks the correlation id echo. */
    private byte[] readResponse(int expectedCorrelationId) throws IOException {
        byte[] prefix = in.readNBytes(4);
        if (prefix.length != 4) {
            throw new EOFException("leader closed the connection: " + prefix.length + " of 4 length bytes");
        }
        int length = ByteBuffer.wrap(prefix).getInt();
        if (length < 4 || length > 100 * 1024 * 1024) {
            throw new IOException("invalid response length " + length);
        }
        byte[] frame = in.readNBytes(length);
        if (frame.length != length) {
            throw new EOFException("truncated response: " + frame.length + " of " + length + " bytes");
        }
        int correlationId = ByteBuffer.wrap(frame, 0, 4).getInt();
        if (correlationId != expectedCorrelationId) {
            throw new IOException("correlation id mismatch: sent " + expectedCorrelationId
                    + ", got " + correlationId);
        }
        return Arrays.copyOfRange(frame, 4, frame.length);    // skip the v0 response header
    }

    /** Parses a Fetch v11 response body (response header already stripped). */
    static List<Data> parseFetchResponse(byte[] body) throws IOException {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        r.int32();                                      // throttle_time_ms
        r.int16();                                      // top-level error_code
        r.int32();                                      // session_id
        int topicCount = r.arrayCount();
        List<Data> out = new ArrayList<>();
        for (int t = 0; t < topicCount; t++) {
            String topic = r.string();
            int partitionCount = r.arrayCount();
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                int error = r.int16();
                long highWatermark = r.int64();
                r.int64();                              // last_stable_offset
                long logStartOffset = r.int64();
                int abortedCount = r.int32();           // nullable array: -1 = null
                for (int a = 0; a < abortedCount; a++) {
                    r.int64();                          // producer_id
                    r.int64();                          // first_offset
                }
                r.int32();                              // preferred_read_replica
                int recordsLength = r.int32();          // nullable bytes: -1 = null
                byte[] records;
                if (recordsLength < 0) {
                    records = new byte[0];
                } else if (recordsLength > r.remaining()) {
                    throw new IOException("records length " + recordsLength + " exceeds the "
                            + r.remaining() + " bytes left");
                } else {
                    records = r.bytes(recordsLength);
                }
                out.add(new Data(topic, index, error, highWatermark, logStartOffset, records));
            }
        }
        if (r.remaining() != 0) {
            throw new IOException("fetch response has " + r.remaining() + " unread bytes");
        }
        return out;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
