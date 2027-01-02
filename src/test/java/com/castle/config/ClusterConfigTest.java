package com.castle.config;

import com.castle.broker.BrokerState;
import com.castle.broker.ClusterTopology;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * cluster.properties: static broker membership, controller, topic declarations and
 * replica assignment — plus the validation that keeps every broker's view identical.
 *
 * <p>Run with: {@code mvn -q -Dtest=ClusterConfigTest test}
 */
class ClusterConfigTest {

    @TempDir
    Path tmp;

    private static InputStream stream(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    private String threeBrokers() {
        return """
                # static three-broker cluster
                cluster.id=castle-test
                log.dirs=%s
                controller=1
                broker.1=127.0.0.1:19092
                broker.2=127.0.0.1:19094
                broker.3=127.0.0.1:19095
                topic.repl.partitions=2
                topic.repl.replicas.0=1,2
                topic.repl.replicas.1=2,3
                """.formatted(tmp);
    }

    @Test
    @DisplayName("parses three brokers, the controller and per-partition replica lists")
    void parsesThreeBrokersAndAssignments() throws IOException {
        ClusterConfig config = ClusterConfig.parse(stream(threeBrokers()));

        assertEquals("castle-test", config.clusterId());
        assertEquals(tmp, config.logRoot());
        assertEquals(1, config.controllerId());
        assertEquals(1, config.numPartitions());
        assertEquals(List.of(1, 2, 3), config.brokers().stream().map(ClusterConfig.Broker::id).toList());
        assertEquals("127.0.0.1", config.broker(2).host());
        assertEquals(19094, config.broker(2).port());
        assertNull(config.broker(9));
        assertEquals("127.0.0.1:19092,127.0.0.1:19094,127.0.0.1:19095", config.bootstrap());

        ClusterConfig.TopicSpec repl = config.topics().get("repl");
        assertNotNull(repl);
        assertEquals(2, repl.partitions());
        assertEquals(List.of(1, 2), repl.replicas(0));
        assertEquals(List.of(2, 3), repl.replicas(1));
        assertNull(repl.replicas(2));
    }

    @Test
    @DisplayName("topology(): leader is the first replica, ISR is the replica list, unassigned partitions default to the controller")
    void topologyFromConfig() throws IOException {
        ClusterConfig config = ClusterConfig.parse(stream(threeBrokers()));
        ClusterTopology topology = config.topology();

        assertEquals(3, topology.nodes().size());
        assertEquals(List.of(1, 2, 3), topology.nodes().stream().map(ClusterTopology.Node::id).toList());
        assertEquals(1, topology.controllerId());
        assertEquals(19095, topology.node(3).port());
        assertNull(topology.node(9));

        ClusterTopology.Assignment p0 = topology.assignment("repl", 0);
        assertEquals(1, p0.leader());
        assertEquals(List.of(1, 2), p0.replicas());
        assertEquals(List.of(1, 2), p0.isr(), "until ISR tracking, the in-sync set is the replica list");
        assertThrows(UnsupportedOperationException.class, () -> p0.replicas().add(3));

        ClusterTopology.Assignment p1 = topology.assignment("repl", 1);
        assertEquals(2, p1.leader());
        assertEquals(List.of(2, 3), p1.replicas());

        ClusterTopology.Assignment unassigned = topology.assignment("other", 0);
        assertEquals(1, unassigned.leader());
        assertEquals(List.of(1), unassigned.replicas());

        assertEquals(List.of(new ClusterTopology.Followed(
                        new ClusterTopology.TopicPartition("repl", 0), topology.node(1))),
                topology.followedBy(2), "broker 2 follows repl-0 from leader 1");
        assertEquals(List.of(new ClusterTopology.Followed(
                        new ClusterTopology.TopicPartition("repl", 1), topology.node(2))),
                topology.followedBy(3), "broker 3 follows repl-1 from leader 2");
        assertEquals(List.of(), topology.followedBy(1), "the leader follows nothing");
    }

    @Test
    @DisplayName("defaults: controller is the lowest broker id, num.partitions 1, a declared partition without replicas uses the controller")
    void defaults() throws IOException {
        ClusterConfig config = ClusterConfig.parse(stream("""
                broker.7=127.0.0.1:29092
                broker.3=127.0.0.1:29094
                topic.t.partitions=2
                """));
        assertEquals(ClusterConfig.DEFAULT_CLUSTER_ID, config.clusterId());
        assertEquals(Path.of("cluster-data"), config.logRoot());
        assertEquals(1, config.numPartitions());
        assertEquals(3, config.controllerId(), "lowest broker id when no controller line names one");
        assertEquals(List.of(3, 7), config.brokers().stream().map(ClusterConfig.Broker::id).toList());

        ClusterTopology topology = config.topology();
        ClusterTopology.Assignment p0 = topology.assignment("t", 0);
        assertEquals(3, p0.leader());
        assertEquals(List.of(3), p0.replicas());
        assertEquals(List.of(3), topology.assignment("t", 1).replicas());
    }

    @Test
    @DisplayName("unknown top-level keys are reported and ignored")
    void unknownKeyIgnored() throws IOException {
        ClusterConfig config = ClusterConfig.parse(stream("""
                listeners=PLAINTEXT://127.0.0.1:9092
                broker.1=127.0.0.1:9092
                """));
        assertEquals(1, config.brokers().size());
    }

    @Test
    @DisplayName("brokerState() gives each broker its own log directory and seeds the declared topics")
    void brokerStatePerBroker() throws Exception {
        ClusterConfig config = ClusterConfig.parse(stream(threeBrokers()));

        try (BrokerState broker1 = config.brokerState(1); BrokerState broker2 = config.brokerState(2)) {
            assertEquals(1, broker1.nodeId());
            assertEquals(19092, broker1.port());
            assertEquals(2, broker2.nodeId());
            assertEquals(19094, broker2.port());
            assertEquals("castle-test", broker2.clusterId());
            assertEquals(2, broker2.topics().get("repl").partitions(), "static topic seeded into the catalog");
            assertEquals(2, broker2.topology().assignment("repl", 1).leader());
            assertEquals(tmp.resolve("broker-1"), broker1.logs().logDir());
            assertEquals(tmp.resolve("broker-2"), broker2.logs().logDir());
        }
    }

    @Test
    @DisplayName("a cluster with no brokers is rejected")
    void noBrokersRejected() {
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("cluster.id=x\n")));
    }

    @Test
    @DisplayName("the controller must be a declared broker")
    void controllerMustBeABroker() {
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                controller=2
                broker.1=127.0.0.1:9092
                """)));
    }

    @Test
    @DisplayName("replica lists are validated against the declared brokers and partitions")
    void replicaAssignmentsValidated() {
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.partitions=1
                topic.t.replicas.0=1,9
                """)), "replica 9 is not a declared broker");
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.partitions=1
                topic.t.replicas.1=1
                """)), "partition 1 was not declared (only 1 partition)");
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.partitions=1
                topic.t.replicas.0=1,1
                """)), "duplicate broker id in a replica list");
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.replicas.0=1
                """)), "replica assignment without a partitions line");
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.partitions=1
                topic.t.replicas.0=
                """)), "empty replica list");
    }

    @Test
    @DisplayName("broker lines and topic keys are parsed strictly")
    void malformedInputRejected() {
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("broker.1=127.0.0.1\n")));
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("broker.1=127.0.0.1:notaport\n")));
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("broker.1=127.0.0.1:70000\n")));
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("broker.x=127.0.0.1:9092\n")));
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream(
                "broker.1=127.0.0.1:9092\nbroker.1=127.0.0.1:9094\n")), "duplicate broker id");
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("no equals sign\n")));
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.partitions=1
                topic.t.replica.0=1
                """)), "unknown topic key shape");
        assertThrows(IOException.class, () -> ClusterConfig.parse(stream("""
                broker.1=127.0.0.1:9092
                topic.t.partitions=0
                """)), "partition count must be positive");
    }
}
