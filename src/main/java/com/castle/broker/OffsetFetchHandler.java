package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * API key 9 — read committed offsets for a group (the consumer's resume point and
 * {@code kafka-consumer-groups.sh --describe}'s offset table).
 *
 * <p>Request v1–5 (schema order):
 * <pre>
 *   group_id  string
 *   topics[]  { name string, partition_indexes[] int32 }   (v2+: nullable — -1 = all)
 * </pre>
 *
 * <p>Response v1–5:
 * <pre>
 *   throttle_time_ms       int32   (v3+)
 *   topics[] {
 *     name string
 *     partitions[] {
 *       partition_index        int32
 *       committed_offset       int64
 *       committed_leader_epoch int32    (v5+)
 *       metadata               string   (nullable)
 *       error_code             int16
 *     }
 *   }
 *   error_code             int16   (v2+, top-level — always 0: castle has one coordinator)
 * </pre>
 *
 * <p>Shapes pinned on reference Kafka 3.9 (9093, 30 Dec):
 * <ul>
 *   <li>a requested topic/partition with no committed offset answers offset -1,
 *       leader epoch -1 (v5+), metadata "" and error 0 — the client then applies
 *       auto.offset.reset;</li>
 *   <li>a null topics array (v2+) answers only the topics/partitions the group has
 *       committed, in insertion order;</li>
 *   <li>an unknown group (or empty group id, which is a legal key here) answers an
 *       empty topics array for null topics, and the -1/-1/"" echo for explicit ones —
 *       always error 0 (GROUP_ID_NOT_FOUND did not exist before v9);</li>
 *   <li>OffsetFetch never validates topic existence: an explicit unknown topic is
 *       echoed like any uncommitted partition;</li>
 *   <li>throttle_time_ms arrives in v3, the leader epoch in v5, the top-level error in
 *       v2; v1 has none of the three.</li>
 * </ul>
 */
public final class OffsetFetchHandler {

    private record TopicRequest(String name, List<Integer> partitions) {
    }

    private record PartitionResult(int index, long offset, int leaderEpoch, String metadata) {
    }

    private record TopicResult(String name, List<PartitionResult> partitions) {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        String groupId = nonNull(r.string());
        int topicCount = r.arrayCount();
        boolean allTopics = version >= 2 && topicCount == -1;
        boolean malformed = topicCount < -1 || (version == 1 && topicCount == -1);
        List<TopicRequest> requested = new ArrayList<>(Math.max(topicCount, 0));
        for (int t = 0; t < topicCount && !malformed; t++) {
            String name = nonNull(r.string());
            int partitionCount = r.arrayCount();
            if (partitionCount < 0) {
                malformed = true;
                break;
            }
            List<Integer> partitions = new ArrayList<>(partitionCount);
            for (int p = 0; p < partitionCount; p++) {
                partitions.add(r.int32());
            }
            requested.add(new TopicRequest(name, partitions));
        }
        if (malformed) {
            return encode(version, List.of());
        }

        Map<OffsetStore.TopicPartition, OffsetStore.CommittedOffset> committed = state.offsets().offsets(groupId);
        List<TopicResult> results = new ArrayList<>();
        if (allTopics) {
            Map<String, List<PartitionResult>> byTopic = new LinkedHashMap<>();
            for (Map.Entry<OffsetStore.TopicPartition, OffsetStore.CommittedOffset> entry : committed.entrySet()) {
                OffsetStore.TopicPartition key = entry.getKey();
                OffsetStore.CommittedOffset value = entry.getValue();
                byTopic.computeIfAbsent(key.topic(), unused -> new ArrayList<>())
                        .add(new PartitionResult(key.partition(), value.offset(), value.leaderEpoch(), value.metadata()));
            }
            for (Map.Entry<String, List<PartitionResult>> topic : byTopic.entrySet()) {
                results.add(new TopicResult(topic.getKey(), topic.getValue()));
            }
        } else {
            for (TopicRequest topic : requested) {
                List<PartitionResult> parts = new ArrayList<>(topic.partitions().size());
                for (int index : topic.partitions()) {
                    OffsetStore.CommittedOffset value = committed.get(new OffsetStore.TopicPartition(topic.name(), index));
                    if (value == null) {
                        parts.add(new PartitionResult(index, -1, -1, ""));
                    } else {
                        parts.add(new PartitionResult(index, value.offset(), value.leaderEpoch(), value.metadata()));
                    }
                }
                results.add(new TopicResult(topic.name(), parts));
            }
        }
        return encode(version, results);
    }

    private static String nonNull(String value) {
        return value == null ? "" : value;
    }

    private static byte[] encode(short version, List<TopicResult> results) {
        ByteWriter w = new ByteWriter(64);
        Responses.throttleTime(w, version, 3);
        w.int32(results.size());
        for (TopicResult topic : results) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartitionResult part : topic.partitions()) {
                w.int32(part.index());
                w.int64(part.offset());
                if (version >= 5) {
                    w.int32(part.leaderEpoch());
                }
                w.string(part.metadata());
                w.int16(0);                             // partition-level error: always NONE
            }
        }
        if (version >= 2) {
            w.int16(0);                                 // top-level error: always NONE
        }
        return w.toByteArray();
    }
}
