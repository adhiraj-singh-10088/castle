package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 8 — commit consumer offsets for a group, persisted to the
 * {@code __consumer_offsets}-style log ({@link OffsetStore}).
 *
 * <p>Request v2–7 (schema order):
 * <pre>
 *   group_id              string
 *   generation_id         int32     (-1 with an empty member id = simple commit, no membership)
 *   member_id             string
 *   group_instance_id     string    (v7+, nullable)
 *   retention_time_ms     int64     (v2–4 only; ignored — retention is broker-side since v5)
 *   topics[] {
 *     name      string
 *     partitions[] {
 *       partition_index        int32
 *       committed_offset       int64
 *       committed_leader_epoch int32    (v6+)
 *       committed_metadata     string   (nullable)
 *     }
 *   }
 * </pre>
 *
 * <p>Response v2–7: throttle_time_ms (v3+), topics[] { name, partitions[] {
 * partition_index, error_code } }. There is no top-level error field — every outcome
 * is per partition, in request order.
 *
 * <p><b>Error precedence matches Kafka's KafkaApis + GroupCoordinator</b> (pinned on
 * 9093, 30 Dec): a partition whose topic/partition does not exist gets
 * UNKNOWN_TOPIC_OR_PARTITION (3) and never reaches the coordinator (so a request whose
 * partitions are all unknown does not register the group); the remaining partitions
 * share one coordinator verdict from {@link GroupCoordinator#validateOffsetCommit}
 * (22 illegal generation, 25 unknown member, 27 rebalance in progress, 82 fenced
 * static instance); then metadata longer than Kafka's {@code offset.metadata.max.bytes}
 * default (4096 characters — Kafka compares the String length) gets
 * OFFSET_METADATA_TOO_LARGE (12) without being stored, while the other partitions in
 * the same request still commit. Null metadata is stored as "" (9093 probe).
 */
public final class OffsetCommitHandler {

    /** Kafka's default {@code offset.metadata.max.bytes}, compared as a String length. */
    static final int MAX_METADATA_LENGTH = 4096;

    private record PartitionInput(int index, long offset, int leaderEpoch, String metadata) {
    }

    private record TopicInput(String name, List<PartitionInput> partitions) {
    }

    private record PartitionResult(int index, ErrorCode error) {
    }

    private record TopicResult(String name, List<PartitionResult> partitions) {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        String groupId = nonNull(r.string());
        int generationId = r.int32();
        String memberId = nonNull(r.string());
        String groupInstanceId = version >= 7 ? r.string() : null;
        if (version <= 4) {
            r.int64();                                  // retention_time_ms — ignored, broker policy since v5
        }
        int topicCount = r.arrayCount();
        List<TopicInput> topics = new ArrayList<>(Math.max(topicCount, 0));
        boolean malformed = topicCount < -1;
        for (int t = 0; t < topicCount && !malformed; t++) {
            String name = nonNull(r.string());
            int partitionCount = r.arrayCount();
            if (partitionCount < -1) {
                malformed = true;
                break;
            }
            List<PartitionInput> partitions = new ArrayList<>(Math.max(partitionCount, 0));
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                long offset = r.int64();
                int leaderEpoch = version >= 6 ? r.int32() : -1;
                String metadata = r.string();
                partitions.add(new PartitionInput(index, offset, leaderEpoch, metadata));
            }
            topics.add(new TopicInput(name, partitions));
        }
        if (malformed) {
            // OffsetCommit's response has no top-level error slot: a negative array count
            // (no real client sends one) answers an empty topics array.
            return encode(version, List.of());
        }

        // KafkaApis filters unknown topics/partitions out first; if none survive, the
        // coordinator is never consulted.
        boolean anyValid = false;
        for (TopicInput topic : topics) {
            TopicCatalog.Topic catalogTopic = state.topics().get(topic.name());
            for (PartitionInput part : topic.partitions()) {
                if (validPartition(catalogTopic, part.index())) {
                    anyValid = true;
                }
            }
        }
        ErrorCode coordinatorError = anyValid
                ? state.groups().validateOffsetCommit(groupId, generationId, memberId, groupInstanceId)
                : ErrorCode.NONE;

        List<TopicResult> results = new ArrayList<>(topics.size());
        for (TopicInput topic : topics) {
            TopicCatalog.Topic catalogTopic = state.topics().get(topic.name());
            List<PartitionResult> partitionResults = new ArrayList<>(topic.partitions().size());
            for (PartitionInput part : topic.partitions()) {
                partitionResults.add(commit(state, topic.name(), catalogTopic, part, coordinatorError, groupId));
            }
            results.add(new TopicResult(topic.name(), partitionResults));
        }
        return encode(version, results);
    }

    private static PartitionResult commit(BrokerState state, String topicName, TopicCatalog.Topic catalogTopic,
            PartitionInput part, ErrorCode coordinatorError, String groupId) {
        if (!validPartition(catalogTopic, part.index())) {
            return new PartitionResult(part.index(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        if (coordinatorError != ErrorCode.NONE) {
            return new PartitionResult(part.index(), coordinatorError);
        }
        String metadata = part.metadata() == null ? "" : part.metadata();
        if (metadata.length() > MAX_METADATA_LENGTH) {
            return new PartitionResult(part.index(), ErrorCode.OFFSET_METADATA_TOO_LARGE);
        }
        try {
            state.offsets().commit(groupId, topicName, part.index(), part.offset(), part.leaderEpoch(), metadata);
            return new PartitionResult(part.index(), ErrorCode.NONE);
        } catch (IOException storageFailure) {
            return new PartitionResult(part.index(), ErrorCode.KAFKA_STORAGE_ERROR);
        }
    }

    private static boolean validPartition(TopicCatalog.Topic catalogTopic, int index) {
        return catalogTopic != null && index >= 0 && index < catalogTopic.partitions();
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
                w.int16(part.error().wire());
            }
        }
        return w.toByteArray();
    }
}
