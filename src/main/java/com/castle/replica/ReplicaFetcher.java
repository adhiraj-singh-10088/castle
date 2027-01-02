package com.castle.replica;

import com.castle.broker.BrokerState;
import com.castle.broker.ClusterTopology;
import com.castle.record.RecordBatch;
import com.castle.storage.PartitionLog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The follower side of replication: one fetcher thread per broker that follows
 * partitions.
 *
 * <p>Thesis of Week 7: <b>a follower is a consumer with a broker id.</b> The fetcher
 * sends the same Fetch API a consumer sends — {@code replica_id} set to this broker's
 * node id instead of -1 — from each followed partition's local log end offset, and
 * appends the batches the leader returns to the local log verbatim (never re-serialised,
 * never decoded). When the local log's next offset equals the leader's, the replica is
 * caught up.
 *
 * <p>One thread per replica, not per partition: all partitions this broker follows are
 * requested in one Fetch per leader (grouped by leader node), long-polling with
 * {@code max_wait_ms} so the leader's delayed-fetch mechanism wakes the follower the
 * moment a producer appends. On a leader it cannot reach, the fetcher closes the
 * connection, logs the failure once and retries after a short delay.
 */
public final class ReplicaFetcher implements AutoCloseable {

    /** How long one fetch may wait on the leader before the leader answers empty. */
    public static final int DEFAULT_MAX_WAIT_MS = 500;
    /** The per-request byte cap the follower asks for. */
    public static final int DEFAULT_MAX_BYTES = 4 * 1024 * 1024;
    /** How long to wait before retrying after a failed fetch (leader down, connection reset). */
    public static final long DEFAULT_RETRY_DELAY_MS = 200;

    private final BrokerState state;
    private final int maxWaitMs;
    private final int maxBytes;
    private final long retryDelayMs;
    private final Map<Integer, FollowerConnection> connections = new ConcurrentHashMap<>();
    private volatile boolean closed;
    private volatile String lastFailure;
    private Thread thread;

    /** Defaults: 500 ms long-poll, 4 MB per fetch, 200 ms retry delay. */
    public ReplicaFetcher(BrokerState state) {
        this(state, DEFAULT_MAX_WAIT_MS, DEFAULT_MAX_BYTES, DEFAULT_RETRY_DELAY_MS);
    }

    public ReplicaFetcher(BrokerState state, int maxWaitMs, int maxBytes, long retryDelayMs) {
        this.state = state;
        this.maxWaitMs = maxWaitMs;
        this.maxBytes = maxBytes;
        this.retryDelayMs = retryDelayMs;
    }

    /**
     * Starts the fetcher thread when this broker follows at least one partition. A
     * broker that leads everything it stores (every single-broker config) starts no
     * thread at all.
     */
    public void start() {
        List<ClusterTopology.Followed> followed = state.topology().followedBy(state.nodeId());
        if (followed.isEmpty()) {
            return;
        }
        StringBuilder summary = new StringBuilder();
        for (ClusterTopology.Followed f : followed) {
            if (summary.length() > 0) {
                summary.append(", ");
            }
            summary.append(f.partition().topic()).append('-').append(f.partition().partition())
                    .append(" <- broker ").append(f.leader().id());
        }
        System.out.printf("broker %d follower fetcher: %s%n", state.nodeId(), summary);
        thread = Thread.ofPlatform().daemon(true)
                .name("replica-fetcher-" + state.nodeId())
                .start(this::run);
    }

    private void run() {
        try {
            while (!closed) {
                try {
                    fetchOnce();
                    if (lastFailure != null) {
                        System.out.printf("follower %d: leader reachable again%n", state.nodeId());
                        lastFailure = null;
                    }
                } catch (IOException | RuntimeException failure) {
                    if (closed) {
                        break;
                    }
                    String message = failure.getClass().getSimpleName() + ": " + failure.getMessage();
                    if (!message.equals(lastFailure)) {
                        System.out.printf("follower %d: fetch failed — %s%n", state.nodeId(), message);
                        lastFailure = message;
                    }
                    closeConnections();
                    pause(retryDelayMs);
                }
            }
        } finally {
            closeConnections();
        }
    }

    /**
     * One fetch round: every followed partition grouped by its leader, one Fetch per
     * leader, then append every batch that came back. Visible for tests that drive a
     * single round by hand.
     */
    void fetchOnce() throws IOException {
        Map<Integer, List<ClusterTopology.Followed>> byLeader = new LinkedHashMap<>();
        for (ClusterTopology.Followed f : state.topology().followedBy(state.nodeId())) {
            byLeader.computeIfAbsent(f.leader().id(), id -> new ArrayList<>()).add(f);
        }
        for (Map.Entry<Integer, List<ClusterTopology.Followed>> group : byLeader.entrySet()) {
            List<FollowerConnection.Request> requests = new ArrayList<>();
            for (ClusterTopology.Followed f : group.getValue()) {
                String topic = f.partition().topic();
                int partition = f.partition().partition();
                PartitionLog log = state.logs().getOrCreate(topic, partition);
                requests.add(new FollowerConnection.Request(topic, partition, log.nextOffset(), maxBytes));
            }
            FollowerConnection connection = connectionTo(group.getKey());
            List<FollowerConnection.Data> data =
                    connection.fetch(state.nodeId(), maxWaitMs, maxBytes, requests);
            for (FollowerConnection.Data partitionData : data) {
                if (partitionData.error() != 0) {
                    // An error partition (out-of-range truncation, unknown topic) fails the
                    // round: the run loop logs it once, closes the connection and retries
                    // after a pause — no immediate-answer spin. Truncation is W8's row.
                    throw new IOException("leader answered " + partitionData.topic() + "-"
                            + partitionData.partition() + " with error " + partitionData.error());
                }
                if (partitionData.records().length == 0) {
                    continue;                            // nothing new — caught up
                }
                PartitionLog log = state.logs().getOrCreate(partitionData.topic(), partitionData.partition());
                appendBatches(log, partitionData.records());
            }
        }
    }

    private FollowerConnection connectionTo(int leaderId) throws IOException {
        FollowerConnection known = connections.get(leaderId);
        if (known != null) {
            return known;
        }
        ClusterTopology.Node leader = state.topology().node(leaderId);
        if (leader == null) {
            throw new IOException("leader " + leaderId + " is not in the topology");
        }
        FollowerConnection fresh = FollowerConnection.connect(leader);
        connections.put(leaderId, fresh);
        return fresh;
    }

    /**
     * Splits a fetch response's records field into batches by their length prefix and
     * appends each one verbatim. The local log assigns its own next offset, which equals
     * the leader's while the replica is in sync; the batch header's baseOffset bytes are
     * rewritten to the same value (the CRC excludes baseOffset, so it still verifies).
     */
    static void appendBatches(PartitionLog log, byte[] records) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(records);
        while (buffer.hasRemaining()) {
            int start = buffer.position();
            RecordBatch.parse(buffer);                  // validates the header and advances past the batch
            log.append(Arrays.copyOfRange(records, start, buffer.position()));
        }
    }

    private void closeConnections() {
        for (FollowerConnection connection : connections.values()) {
            try {
                connection.close();
            } catch (IOException ignored) {
                // closing a dead connection is best effort
            }
        }
        connections.clear();
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        closed = true;
        closeConnections();
        Thread running = thread;
        if (running != null) {
            running.interrupt();
            try {
                running.join(2000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
