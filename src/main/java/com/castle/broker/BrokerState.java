package com.castle.broker;

/**
 * Identity and shared state for the single broker this process runs.
 *
 * <p>Everything here is in memory. There is no storage layer yet: topics vanish when the
 * process stops, and come back only when a client asks for them again.
 */
public final class BrokerState {

    private final int nodeId;
    private final String host;
    private final int port;
    private final String clusterId;
    private final TopicCatalog topics;

    public BrokerState(int nodeId, String host, int port, String clusterId, TopicCatalog topics) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.clusterId = clusterId;
        this.topics = topics;
    }

    /** The only broker in the cluster: node 1, itself the controller, one default partition. */
    public static BrokerState singleBroker(String host, int port) {
        return new BrokerState(1, host, port, "castle-local-0001", new TopicCatalog(1));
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
}
