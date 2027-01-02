package com.castle.broker;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * The static shape of the cluster: which brokers exist, who the controller is, and
 * who leads and replicates each partition.
 *
 * <p>PLAN.md's Week 7 scope decision: no controller, no automatic leader election —
 * partition assignment comes from a static config file ({@code cluster.properties},
 * parsed by {@code config/ClusterConfig}). Every broker reads the same file and builds
 * the same view, so all of them answer Metadata identically without a metadata log.
 *
 * <p>A partition with no explicit assignment (a topic auto-created by Metadata, or
 * created via CreateTopics) falls back to a single replica on the controller. That
 * keeps the single-broker behaviour byte-identical: the only node is the controller,
 * so the default assignment is "this broker leads, one replica".
 */
public final class ClusterTopology {

    /** One broker as Metadata reports it. */
    public record Node(int id, String host, int port) {
    }

    /**
     * One partition's static assignment: the leader and the replica list (the leader
     * is in the list, Kafka-style, and is normally its first element).
     *
     * <p>Until ISR tracking lands (W7 Sat 23 Jan), the in-sync set is the full replica
     * list — a static cluster has no way for a replica to be out of sync yet.
     */
    public record Assignment(int leader, List<Integer> replicas) {

        public Assignment {
            replicas = List.copyOf(replicas);
        }

        /** The in-sync replicas — all replicas until W7 Sat 23 Jan tracks recency. */
        public List<Integer> isr() {
            return replicas;
        }
    }

    /** (topic, partition) — the key an assignment is stored under. */
    public record TopicPartition(String topic, int partition) {
    }

    /** A partition this broker follows: which partition, and which node leads it. */
    public record Followed(TopicPartition partition, Node leader) {
    }

    private final List<Node> nodes;
    private final int controllerId;
    private final Map<TopicPartition, Assignment> assignments;
    private final int defaultLeaderId;

    public ClusterTopology(List<Node> nodes, int controllerId, Map<TopicPartition, Assignment> assignments,
            int defaultLeaderId) {
        List<Node> sorted = new ArrayList<>(nodes);
        sorted.sort(Comparator.comparingInt(Node::id));
        this.nodes = List.copyOf(sorted);
        this.controllerId = controllerId;
        this.assignments = Map.copyOf(assignments);
        this.defaultLeaderId = defaultLeaderId;
    }

    /** The single-broker cluster: this broker is the only node, the controller, every leader. */
    public static ClusterTopology single(int nodeId, String host, int port) {
        return new ClusterTopology(List.of(new Node(nodeId, host, port)), nodeId, Map.of(), nodeId);
    }

    /** All brokers, sorted by node id — Metadata's brokers array, in a deterministic order. */
    public List<Node> nodes() {
        return nodes;
    }

    public int controllerId() {
        return controllerId;
    }

    /** The node with this id, or null when the topology has no such broker. */
    public Node node(int id) {
        for (Node node : nodes) {
            if (node.id() == id) {
                return node;
            }
        }
        return null;
    }

    /** The explicit assignment for a partition, or the controller-only default. */
    public Assignment assignment(String topic, int partition) {
        Assignment explicit = assignments.get(new TopicPartition(topic, partition));
        if (explicit != null) {
            return explicit;
        }
        return new Assignment(defaultLeaderId, List.of(defaultLeaderId));
    }

    /** True when {@code brokerId} is the leader of the partition. */
    public boolean leads(int brokerId, String topic, int partition) {
        return assignment(topic, partition).leader() == brokerId;
    }

    /**
     * The partitions {@code brokerId} follows: explicit assignments where it is a
     * replica but not the leader. The single-broker default follows nothing.
     */
    public List<Followed> followedBy(int brokerId) {
        List<Followed> followed = new ArrayList<>();
        for (Map.Entry<TopicPartition, Assignment> entry : assignments.entrySet()) {
            Assignment assignment = entry.getValue();
            if (assignment.leader() != brokerId && assignment.replicas().contains(brokerId)) {
                followed.add(new Followed(entry.getKey(), node(assignment.leader())));
            }
        }
        followed.sort(Comparator.comparing((Followed f) -> f.partition().topic())
                .thenComparingInt(f -> f.partition().partition()));
        return followed;
    }
}
