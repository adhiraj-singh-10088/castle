package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.storage.PartitionLogs;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Metadata: broker list, cluster id, controller, partition leadership, auto-create, and the
 * version-dependent fields (v8 vs v3).
 *
 * <p>Run with: {@code mvn -q -Dtest=MetadataHandlerTest test}
 */
class MetadataHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state() throws Exception {
        return BrokerState.singleBroker("127.0.0.1", 9092, tmp);
    }

    private static ByteBuffer requestV8(List<String> topics, boolean allowAutoCreate) {
        ByteWriter w = new ByteWriter();
        w.int32(topics.size());
        for (String topic : topics) {
            w.string(topic);
        }
        w.bool(allowAutoCreate);
        w.bool(false);                    // include_cluster_authorized_operations
        w.bool(false);                    // include_topic_authorized_operations
        return ByteBuffer.wrap(w.toByteArray());
    }

    private static ByteBuffer allTopicsV8() {
        ByteWriter w = new ByteWriter();
        w.int32(-1);                      // null array = all topics
        w.bool(false);
        w.bool(false);
        w.bool(false);
        return ByteBuffer.wrap(w.toByteArray());
    }

    @Test
    @DisplayName("answers with one broker, the cluster id and a controller — then no topics")
    void answersWithBrokerClusterAndController() throws Exception {
        BrokerState state = state();

        ByteReader r = new ByteReader(ByteBuffer.wrap(
                MetadataHandler.handle((short) 8, requestV8(List.of(), false), state)));
        assertEquals(0, r.int32());        // throttle_time_ms
        assertEquals(1, r.arrayCount());   // one broker
        assertEquals(1, r.int32());        // node id
        assertEquals("127.0.0.1", r.string());
        assertEquals(9092, r.int32());
        assertNull(r.string());            // rack
        assertEquals(state.clusterId(), r.string());
        assertEquals(1, r.int32());        // controller id
        assertEquals(0, r.arrayCount());   // no topics yet
        assertEquals(Integer.MIN_VALUE, r.int32());   // cluster_authorized_operations
        assertEquals(0, r.remaining());
    }

    @Test
    @DisplayName("a missing topic comes back as error 3 with zero partitions")
    void unknownTopicIsError3() throws Exception {
        BrokerState state = state();

        ByteReader r = new ByteReader(ByteBuffer.wrap(
                MetadataHandler.handle((short) 8, requestV8(List.of("missing"), false), state)));
        r.int32();
        int brokers = r.arrayCount();
        for (int i = 0; i < brokers; i++) {
            r.int32();
            r.string();
            r.int32();
            r.string();
        }
        r.string();
        r.int32();
        assertEquals(1, r.arrayCount());
        assertEquals(3, r.int16());        // UNKNOWN_TOPIC_OR_PARTITION
        assertEquals("missing", r.string());
        assertEquals(false, r.bool());     // is_internal
        assertEquals(0, r.arrayCount());   // no partitions
    }

    @Test
    @DisplayName("allow_auto_topic_creation creates the topic with the default partition count")
    void autoCreateCreatesTopic() throws Exception {
        BrokerState state = state();

        byte[] body = MetadataHandler.handle((short) 8, requestV8(List.of("fresh"), true), state);
        assertNotNull(state.topics().get("fresh"));
        assertEquals(1, state.topics().get("fresh").partitions());

        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        r.int32();
        int brokers = r.arrayCount();
        for (int i = 0; i < brokers; i++) {
            r.int32();
            r.string();
            r.int32();
            r.string();
        }
        r.string();
        r.int32();
        assertEquals(1, r.arrayCount());
        assertEquals(0, r.int16());        // NONE
        assertEquals("fresh", r.string());
        assertEquals(false, r.bool());
        assertEquals(1, r.arrayCount());   // one partition
        assertEquals(0, r.int16());        // partition error code
        assertEquals(0, r.int32());        // partition index
        assertEquals(1, r.int32());        // leader
        assertEquals(0, r.int32());        // leader epoch (v7+)
        assertEquals(1, r.arrayCount());
        assertEquals(1, r.int32());        // replica nodes: [1]
        assertEquals(1, r.arrayCount());
        assertEquals(1, r.int32());        // isr nodes: [1]
        assertEquals(0, r.arrayCount());   // offline replicas (v5+)
        assertEquals(Integer.MIN_VALUE, r.int32());   // topic_authorized_operations
        assertEquals(Integer.MIN_VALUE, r.int32());   // cluster_authorized_operations
        assertEquals(0, r.remaining());
    }

    @Test
    @DisplayName("a null topics array returns every topic, sorted by name")
    void nullTopicsReturnsAll() throws Exception {
        BrokerState state = state();
        state.topics().create("beta", 1);
        state.topics().create("alpha", 2);

        ByteReader r = new ByteReader(ByteBuffer.wrap(
                MetadataHandler.handle((short) 8, allTopicsV8(), state)));
        r.int32();
        int brokers = r.arrayCount();
        for (int i = 0; i < brokers; i++) {
            r.int32();
            r.string();
            r.int32();
            r.string();
        }
        r.string();
        r.int32();
        assertEquals(2, r.arrayCount());
        assertEquals(0, r.int16());
        assertEquals("alpha", r.string());
    }

    @Test
    @DisplayName("multi-broker: all three brokers, the controller, and per-partition leader and replica lists")
    void multiBrokerListsAllBrokersAndReplicas() throws Exception {
        List<ClusterTopology.Node> nodes = List.of(
                new ClusterTopology.Node(1, "127.0.0.1", 9092),
                new ClusterTopology.Node(2, "127.0.0.1", 9094),
                new ClusterTopology.Node(3, "127.0.0.1", 9095));
        Map<ClusterTopology.TopicPartition, ClusterTopology.Assignment> assignments = Map.of(
                new ClusterTopology.TopicPartition("multi", 0), new ClusterTopology.Assignment(1, List.of(1, 2)),
                new ClusterTopology.TopicPartition("multi", 1), new ClusterTopology.Assignment(2, List.of(2, 3)));
        ClusterTopology topology = new ClusterTopology(nodes, 1, assignments, 1);

        // Broker 2 answers — a follower for partition 0 — and still names broker 1 its leader.
        try (BrokerState state = new BrokerState(2, "127.0.0.1", 9094, "castle-local-0001",
                new TopicCatalog(1), new PartitionLogs(tmp), topology)) {
            state.topics().create("multi", 2);

            ByteReader r = new ByteReader(ByteBuffer.wrap(
                    MetadataHandler.handle((short) 8, requestV8(List.of("multi"), false), state)));
            assertEquals(0, r.int32());        // throttle_time_ms
            assertEquals(3, r.arrayCount());   // all three brokers
            for (int id = 1; id <= 3; id++) {
                assertEquals(id, r.int32());
                assertEquals("127.0.0.1", r.string());
                int port = r.int32();
                if (id == 1) {
                    assertEquals(9092, port);
                } else if (id == 2) {
                    assertEquals(9094, port);
                } else {
                    assertEquals(9095, port);
                }
                assertNull(r.string());        // rack
            }
            assertEquals("castle-local-0001", r.string());
            assertEquals(1, r.int32());        // controller: node 1
            assertEquals(1, r.arrayCount());
            assertEquals(0, r.int16());        // topic error
            assertEquals("multi", r.string());
            assertEquals(false, r.bool());     // is_internal
            assertEquals(2, r.arrayCount());

            // partition 0: leader 1, replicas [1,2], isr [1,2], offline []
            assertEquals(0, r.int16());
            assertEquals(0, r.int32());
            assertEquals(1, r.int32());        // leader
            assertEquals(0, r.int32());        // leader epoch (v7+)
            assertEquals(2, r.arrayCount());
            assertEquals(1, r.int32());
            assertEquals(2, r.int32());
            assertEquals(2, r.arrayCount());
            assertEquals(1, r.int32());
            assertEquals(2, r.int32());
            assertEquals(0, r.arrayCount());

            // partition 1: leader 2, replicas [2,3], isr [2,3]
            assertEquals(0, r.int16());
            assertEquals(1, r.int32());
            assertEquals(2, r.int32());        // leader
            assertEquals(0, r.int32());
            assertEquals(2, r.arrayCount());
            assertEquals(2, r.int32());
            assertEquals(3, r.int32());
            assertEquals(2, r.arrayCount());
            assertEquals(2, r.int32());
            assertEquals(3, r.int32());
            assertEquals(0, r.arrayCount());

            assertEquals(Integer.MIN_VALUE, r.int32());   // topic_authorized_operations
            assertEquals(Integer.MIN_VALUE, r.int32());   // cluster_authorized_operations
            assertEquals(0, r.remaining());
        }
    }

    @Test
    @DisplayName("v3 request has no auto-create flag, and its response has no epoch or offline replicas")
    void v3EncodingDiffersFromV8() throws Exception {
        BrokerState state = state();
        state.topics().create("alpha", 1);

        ByteWriter w = new ByteWriter();
        w.int32(1).string("alpha");        // v3 request: topics only
        ByteReader r = new ByteReader(ByteBuffer.wrap(
                MetadataHandler.handle((short) 3, ByteBuffer.wrap(w.toByteArray()), state)));

        assertEquals(0, r.int32());        // throttle_time_ms (v3+)
        assertEquals(1, r.arrayCount());
        assertEquals(1, r.int32());
        assertEquals("127.0.0.1", r.string());
        assertEquals(9092, r.int32());
        assertNull(r.string());            // rack, v1+
        assertEquals(state.clusterId(), r.string());
        assertEquals(1, r.int32());
        assertEquals(1, r.arrayCount());
        assertEquals(0, r.int16());
        assertEquals("alpha", r.string());
        assertEquals(false, r.bool());
        assertEquals(1, r.arrayCount());
        assertEquals(0, r.int16());
        assertEquals(0, r.int32());
        assertEquals(1, r.int32());
        // v3 < 7: no leader epoch; v3 < 5: no offline replicas; v3 < 8: no authorized ops
        assertEquals(1, r.arrayCount());
        assertEquals(1, r.int32());        // replica nodes
        assertEquals(1, r.arrayCount());
        assertEquals(1, r.int32());        // isr nodes
        assertEquals(0, r.remaining());
    }
}
