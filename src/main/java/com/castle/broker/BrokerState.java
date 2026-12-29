package com.castle.broker;

import com.castle.storage.PartitionLogs;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Identity and shared state for the single broker this process runs: who it is, what
 * topics exist, where the partition logs live, and the delayed-response watch list.
 *
 * <p>Topic metadata is still in memory (it is rebuilt from clients asking again);
 * record data is on disk, behind {@link PartitionLogs}. Closing the state closes the
 * open partition logs — the owner of a {@code BrokerState} is the one that stops it.
 */
public final class BrokerState implements Closeable {

    private final int nodeId;
    private final String host;
    private final int port;
    private final String clusterId;
    private final TopicCatalog topics;
    private final PartitionLogs logs;
    private final DelayedOperations delayed = new DelayedOperations();
    private final GroupCoordinator groups = new GroupCoordinator();
    private final AtomicLong producerIds = new AtomicLong();

    public BrokerState(int nodeId, String host, int port, String clusterId, TopicCatalog topics,
            PartitionLogs logs) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.clusterId = clusterId;
        this.topics = topics;
        this.logs = logs;
    }

    /** The only broker in the cluster: node 1, itself the controller, one default partition. */
    public static BrokerState singleBroker(String host, int port, Path logDir) {
        return new BrokerState(1, host, port, "castle-local-0001", new TopicCatalog(1), new PartitionLogs(logDir));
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

    public DelayedOperations delayed() {
        return delayed;
    }

    /** The consumer-group membership state machine (in memory; durable offsets land in Week 6). */
    public GroupCoordinator groups() {
        return groups;
    }

    /** A fresh producer id for InitProducerId — unique per request, starting at 0. */
    public long nextProducerId() {
        return producerIds.getAndIncrement();
    }

    @Override
    public void close() throws IOException {
        logs.close();
    }
}
