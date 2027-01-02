package com.castle.broker;

import com.castle.storage.PartitionLogs;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Identity and shared state for the one broker this process runs: who it is, what
 * topics exist, where the partition logs live, the static cluster topology it reads
 * its leader/replica assignments from, and the delayed-response watch list.
 *
 * <p>Topic metadata is in memory but rebuilt from the partition directories at startup
 * ({@link TopicCatalog#rebuild}); record data is on disk, behind {@link PartitionLogs}.
 * Closing the state closes the open partition logs — the owner of a {@code BrokerState}
 * is the one that stops it.
 */
public final class BrokerState implements Closeable {

    private final int nodeId;
    private final String host;
    private final int port;
    private final String clusterId;
    private final TopicCatalog topics;
    private final PartitionLogs logs;
    private final ClusterTopology topology;
    private final OffsetStore offsets;
    private final DelayedOperations delayed = new DelayedOperations();
    private final GroupCoordinator groups = new GroupCoordinator();
    private final AtomicLong producerIds = new AtomicLong();

    public BrokerState(int nodeId, String host, int port, String clusterId, TopicCatalog topics,
            PartitionLogs logs) throws IOException {
        this(nodeId, host, port, clusterId, topics, logs, ClusterTopology.single(nodeId, host, port));
    }

    public BrokerState(int nodeId, String host, int port, String clusterId, TopicCatalog topics,
            PartitionLogs logs, ClusterTopology topology) throws IOException {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.clusterId = clusterId;
        this.topics = topics;
        this.logs = logs;
        this.topology = topology;
        // The offsets log is opened eagerly so startup replays and compacts it before the
        // broker answers anything — a corrupt offsets log fails the start, not a request.
        // The partition logs are already ours at this point, so a failed open closes them
        // before rethrowing: a failing constructor must not leak their channels.
        OffsetStore opened;
        try {
            opened = OffsetStore.open(logs.logDir());
        } catch (IOException | RuntimeException failed) {
            try {
                logs.close();
            } catch (IOException closeFailure) {
                failed.addSuppressed(closeFailure);
            }
            throw failed;
        }
        this.offsets = opened;
    }

    /** The only broker in the cluster: node 1, itself the controller, one default partition. */
    public static BrokerState singleBroker(String host, int port, Path logDir) throws IOException {
        return new BrokerState(1, host, port, "castle-local-0001",
                TopicCatalog.rebuild(logDir, 1), new PartitionLogs(logDir));
    }

    public int nodeId() {
        return nodeId;
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    public String clusterId() {
        return clusterId;
    }

    public TopicCatalog topics() {
        return topics;
    }

    public PartitionLogs logs() {
        return logs;
    }

    /**
     * The static cluster view: every broker, the controller, and who leads and
     * replicates each partition. Single-broker state gets a one-node topology where
     * this broker is everything; a multi-broker cluster reads it from the config file.
     */
    public ClusterTopology topology() {
        return topology;
    }

    public DelayedOperations delayed() {
        return delayed;
    }

    /** The consumer-group membership state machine (in memory; durable offsets live in {@link #offsets}). */
    public GroupCoordinator groups() {
        return groups;
    }

    /** Committed consumer offsets, durable in the {@code __consumer_offsets}-style log. */
    public OffsetStore offsets() {
        return offsets;
    }

    /** A fresh producer id for InitProducerId — unique per request, starting at 0. */
    public long nextProducerId() {
        return producerIds.getAndIncrement();
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (Closeable closeable : new Closeable[] {logs, offsets}) {
            try {
                closeable.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
