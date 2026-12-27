package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.record.TestBatches;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * ListOffsets v1–5: earliest/latest offsets, the version-guarded response fields, and the
 * error and no-result shapes pinned against reference Kafka 3.9 raw-frame probes on 9093.
 *
 * <p>Run with: {@code mvn -q -Dtest=ListOffsetsHandlerTest test}
 */
class ListOffsetsHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws IOException {
        state = BrokerState.singleBroker("127.0.0.1", 0, tmp);
        state.topics().create("demo", 1);
        state.logs().getOrCreate("demo", 0)
                .append(TestBatches.batch(0, 1000L, "a", "b", "c"));
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    // ---- request/response builders ---------------------------------------------------

    private record PartitionReq(int index, long timestamp) {
    }

    private record TopicReq(String name, List<PartitionReq> partitions) {
    }

    private record PartitionResp(int index, int errorCode, long timestamp, long offset,
            int leaderEpoch) {
    }

    private record TopicResp(String name, List<PartitionResp> partitions) {
    }

    private static ByteBuffer request(short version, List<TopicReq> topics) {
        ByteWriter w = new ByteWriter();
        w.int32(-1);                                     // replica_id — ignored
        if (version >= 2) {
            w.int8(0);                                   // isolation_level — ignored
        }
        w.int32(topics.size());
        for (TopicReq topic : topics) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartitionReq partition : topic.partitions()) {
                w.int32(partition.index());
                if (version >= 4) {
                    w.int32(-1);                         // current_leader_epoch — ignored
                }
                w.int64(partition.timestamp());
            }
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private static ByteBuffer requestTopicsCount(short version, int count) {
        ByteWriter w = new ByteWriter();
        w.int32(-1);                                     // replica_id
        if (version >= 2) {
            w.int8(0);                                   // isolation_level
        }
        w.int32(count);                                  // topics array count (0 or -1)
        return ByteBuffer.wrap(w.toByteArray());
    }

    private static List<TopicResp> parse(short version, byte[] responseBytes) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(responseBytes));
        if (version >= 2) {
            assertEquals(0, r.int32());                  // throttle_time_ms
        }
        int topicCount = r.arrayCount();
        List<TopicResp> topics = new ArrayList<>(Math.max(topicCount, 0));
        for (int t = 0; t < topicCount; t++) {
            String name = r.string();
            int partitionCount = r.arrayCount();
            List<PartitionResp> partitions = new ArrayList<>(Math.max(partitionCount, 0));
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                int errorCode = r.int16();
                long timestamp = r.int64();
                long offset = r.int64();
                int leaderEpoch = version >= 4 ? r.int32() : 0;
                partitions.add(new PartitionResp(index, errorCode, timestamp, offset, leaderEpoch));
            }
            topics.add(new TopicResp(name, partitions));
        }
        assertEquals(0, r.remaining());
        return topics;
    }

    private static List<TopicReq> singleTopic(String topic, PartitionReq partition) {
        return List.of(new TopicReq(topic, List.of(partition)));
    }

    // ---- earliest / latest -----------------------------------------------------------

    @Test
    @DisplayName("v1 earliest and latest: no throttle, no leader_epoch, offsets 0 and 3")
    void v1EarliestAndLatest() {
        byte[] earliest = ListOffsetsHandler.handle((short) 1,
                request((short) 1, singleTopic("demo", new PartitionReq(0, -2L))), state);
        List<TopicResp> earliestTopics = parse((short) 1, earliest);
        TopicResp earliestTopic = earliestTopics.get(0);
        assertEquals("demo", earliestTopic.name());
        PartitionResp e = earliestTopic.partitions().get(0);
        assertEquals(0, e.index());
        assertEquals(0, e.errorCode());
        assertEquals(-1L, e.timestamp());
        assertEquals(0L, e.offset());

        byte[] latest = ListOffsetsHandler.handle((short) 1,
                request((short) 1, singleTopic("demo", new PartitionReq(0, -1L))), state);
        PartitionResp l = parse((short) 1, latest).get(0).partitions().get(0);
        assertEquals(0, l.errorCode());
        assertEquals(-1L, l.timestamp());
        assertEquals(3L, l.offset());
    }

    @Test
    @DisplayName("v5 earliest and latest: throttle 0 first, leader_epoch 0 last")
    void v5EarliestAndLatest() {
        byte[] earliest = ListOffsetsHandler.handle((short) 5,
                request((short) 5, singleTopic("demo", new PartitionReq(0, -2L))), state);
        PartitionResp e = parse((short) 5, earliest).get(0).partitions().get(0);
        assertEquals(0, e.errorCode());
        assertEquals(-1L, e.timestamp());
        assertEquals(0L, e.offset());
        assertEquals(0, e.leaderEpoch());

        byte[] latest = ListOffsetsHandler.handle((short) 5,
                request((short) 5, singleTopic("demo", new PartitionReq(0, -1L))), state);
        PartitionResp l = parse((short) 5, latest).get(0).partitions().get(0);
        assertEquals(0, l.errorCode());
        assertEquals(-1L, l.timestamp());
        assertEquals(3L, l.offset());
        assertEquals(0, l.leaderEpoch());
    }

    @Test
    @DisplayName("v2 has a throttle field and ends the partition at offset — no leader_epoch")
    void v2ShapeHasThrottleNoLeaderEpoch() {
        // A v2 partition entry is 4+2+8+8 = 22 bytes after the per-topic header. The strict
        // parse in parse() leaves 0 remaining, which proves no leader_epoch was appended.
        byte[] response = ListOffsetsHandler.handle((short) 2,
                request((short) 2, singleTopic("demo", new PartitionReq(0, -1L))), state);
        PartitionResp p = parse((short) 2, response).get(0).partitions().get(0);
        assertEquals(0, p.errorCode());
        assertEquals(3L, p.offset());
    }

    @Test
    @DisplayName("v4 has both throttle_time_ms and leader_epoch")
    void v4ShapeHasThrottleAndLeaderEpoch() {
        byte[] response = ListOffsetsHandler.handle((short) 4,
                request((short) 4, singleTopic("demo", new PartitionReq(0, -2L))), state);
        PartitionResp p = parse((short) 4, response).get(0).partitions().get(0);
        assertEquals(0, p.errorCode());
        assertEquals(0L, p.offset());
        assertEquals(0, p.leaderEpoch());
    }

    // ---- error and no-result shapes ---------------------------------------------------

    @Test
    @DisplayName("unknown topic on v5: error 3, timestamp -1, offset -1, leader_epoch -1")
    void unknownTopicIsError3() {
        byte[] response = ListOffsetsHandler.handle((short) 5,
                request((short) 5, singleTopic("ghost", new PartitionReq(0, -1L))), state);
        List<TopicResp> topics = parse((short) 5, response);
        assertEquals("ghost", topics.get(0).name());
        PartitionResp p = topics.get(0).partitions().get(0);
        assertEquals(0, p.index());
        assertEquals(3, p.errorCode());
        assertEquals(-1L, p.timestamp());
        assertEquals(-1L, p.offset());
        assertEquals(-1, p.leaderEpoch());
    }

    @Test
    @DisplayName("unknown partition on v5: same error shape as an unknown topic")
    void unknownPartitionIsError3() {
        byte[] response = ListOffsetsHandler.handle((short) 5,
                request((short) 5, singleTopic("demo", new PartitionReq(1, -1L))), state);
        PartitionResp p = parse((short) 5, response).get(0).partitions().get(0);
        assertEquals(1, p.index());
        assertEquals(3, p.errorCode());
        assertEquals(-1L, p.timestamp());
        assertEquals(-1L, p.offset());
        assertEquals(-1, p.leaderEpoch());
    }

    @Test
    @DisplayName("timestamp >= 0 is the not-implemented stub: error 0, timestamp -1, offset -1")
    void timestampSearchIsStubbed() {
        byte[] response = ListOffsetsHandler.handle((short) 5,
                request((short) 5, singleTopic("demo", new PartitionReq(0, 1234L))), state);
        PartitionResp p = parse((short) 5, response).get(0).partitions().get(0);
        assertEquals(0, p.errorCode());
        assertEquals(-1L, p.timestamp());
        assertEquals(-1L, p.offset());
        assertEquals(0, p.leaderEpoch());
    }

    // ---- empty topics array ----------------------------------------------------------

    @Test
    @DisplayName("topics count 0 answers throttle 0 then an empty topics array")
    void emptyTopicsArray() {
        byte[] response = ListOffsetsHandler.handle((short) 5,
                requestTopicsCount((short) 5, 0), state);
        assertEquals(0, parse((short) 5, response).size());
    }

    @Test
    @DisplayName("null topics array (count -1) is answered as an empty topics array")
    void nullTopicsArray() {
        byte[] response = ListOffsetsHandler.handle((short) 1,
                requestTopicsCount((short) 1, -1), state);
        assertEquals(0, parse((short) 1, response).size());
    }
}
