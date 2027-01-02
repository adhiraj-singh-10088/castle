package com.castle.broker;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ClusterTopology: the static cluster view — nodes, controller, leader/replica lookup
 * and the follower list a replica fetcher reads.
 *
 * <p>Run with: {@code mvn -q -Dtest=ClusterTopologyTest test}
 */
class ClusterTopologyTest {

    private static ClusterTopology multiBroker() {
        List<ClusterTopology.Node> nodes = List.of(
                new ClusterTopology.Node(3, "127.0.0.1", 9095),
                new ClusterTopology.Node(1, "127.0.0.1", 9092),
                new ClusterTopology.Node(2, "127.0.0.1", 9094));
        Map<ClusterTopology.TopicPartition, ClusterTopology.Assignment> assignments = Map.of(
                new ClusterTopology.TopicPartition("repl", 0), new ClusterTopology.Assignment(1, List.of(1, 2)),
                new ClusterTopology.TopicPartition("repl", 1), new ClusterTopology.Assignment(2, List.of(2, 3)));
        return new ClusterTopology(nodes, 1, assignments, 1);
    }

    @Test
    @DisplayName("single-broker topology: this broker is the only node, the controller and every leader")
    void singleBroker() {
        ClusterTopology topology = ClusterTopology.single(7, "127.0.0.1", 9092);

        assertEquals(List.of(new ClusterTopology.Node(7, "127.0.0.1", 9092)), topology.nodes());
        assertEquals(7, topology.controllerId());
        ClusterTopology.Assignment assignment = topology.assignment("anything", 3);
        assertEquals(7, assignment.leader());
        assertEquals(List.of(7), assignment.replicas());
        assertEquals(List.of(7), assignment.isr());
        assertTrue(topology.leads(7, "anything", 3));
        assertFalse(topology.leads(8, "anything", 3));
        assertEquals(List.of(), topology.followedBy(7), "a single broker follows nothing");
    }

    @Test
    @DisplayName("multi-broker topology: nodes sort by id, explicit assignments win, the rest default to the controller")
    void multiBrokerTopology() {
        ClusterTopology topology = multiBroker();

        assertEquals(List.of(1, 2, 3), topology.nodes().stream().map(ClusterTopology.Node::id).toList());
        assertEquals(1, topology.controllerId());
        assertEquals(9095, topology.node(3).port());
        assertNull(topology.node(9));

        assertTrue(topology.leads(1, "repl", 0));
        assertFalse(topology.leads(2, "repl", 0));
        assertTrue(topology.leads(2, "repl", 1));
        assertFalse(topology.leads(1, "repl", 1));

        ClusterTopology.Assignment defaulted = topology.assignment("undeclared", 0);
        assertEquals(1, defaulted.leader());
        assertEquals(List.of(1), defaulted.replicas());
    }

    @Test
    @DisplayName("followedBy: a broker follows exactly the partitions where it is a non-leader replica")
    void followedBy() {
        ClusterTopology topology = multiBroker();

        assertEquals(List.of(new ClusterTopology.Followed(
                        new ClusterTopology.TopicPartition("repl", 0), topology.node(1))),
                topology.followedBy(2), "broker 2 is the follower of repl-0");
        assertEquals(List.of(new ClusterTopology.Followed(
                        new ClusterTopology.TopicPartition("repl", 1), topology.node(2))),
                topology.followedBy(3), "broker 3 is the follower of repl-1");
        assertEquals(List.of(), topology.followedBy(1), "broker 1 leads every partition it is in");
        assertEquals(List.of(), topology.followedBy(9), "an unknown broker follows nothing");
    }
}
