package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;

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
