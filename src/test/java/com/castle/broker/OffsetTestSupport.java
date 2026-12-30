package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.castle.broker.GroupTestSupport.establish;
import static com.castle.broker.GroupTestSupport.syncBytes;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Wire builders and parsers for the Week 6 OffsetCommit/OffsetFetch unit tests, plus
 * the two group-setup helpers they share (a STABLE group and a COMPLETING_REBALANCE
 * group) built through the Week 5 handlers.
 */
final class OffsetTestSupport {

    private OffsetTestSupport() {
    }

    /** One partition entry of an OffsetCommit request. */
    record CommitPartition(int index, long offset, int leaderEpoch, String metadata) {
    }

    static ByteBuffer commitRequest(short version, String groupId, int generationId, String memberId,
            String groupInstanceId, long retentionMs, Map<String, List<CommitPartition>> topics) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        if (version >= 1) {
            w.int32(generationId);
            w.string(memberId);
        }
        if (version >= 7) {
            w.string(groupInstanceId);
        }
        if (version >= 2 && version <= 4) {
            w.int64(retentionMs);
        }
        w.int32(topics.size());
        for (Map.Entry<String, List<CommitPartition>> topic : topics.entrySet()) {
            w.string(topic.getKey());
            w.int32(topic.getValue().size());
            for (CommitPartition part : topic.getValue()) {
                w.int32(part.index());
                w.int64(part.offset());
                if (version >= 6) {
                    w.int32(part.leaderEpoch());
                }
                w.string(part.metadata());
            }
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    record CommitTopicResp(String name, List<PartitionError> partitions) {
    }

    record PartitionError(int index, int error) {
    }

    static List<CommitTopicResp> parseCommitResponse(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 3) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int topicCount = r.arrayCount();
        List<CommitTopicResp> topics = new ArrayList<>(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String name = r.string();
            int partCount = r.arrayCount();
            List<PartitionError> parts = new ArrayList<>(partCount);
            for (int p = 0; p < partCount; p++) {
                parts.add(new PartitionError(r.int32(), r.int16()));
            }
            topics.add(new CommitTopicResp(name, parts));
        }
        assertEquals(0, r.remaining());
        return topics;
    }

    /** Convenience: one-topic, one-partition commit; returns the partition error code. */
    static int commitOne(BrokerState state, short version, String groupId, int generationId,
            String memberId, String instanceId, String topic, int partition, long offset,
            int leaderEpoch, String metadata) {
        ByteBuffer body = commitRequest(version, groupId, generationId, memberId, instanceId, -1,
                Map.of(topic, List.of(new CommitPartition(partition, offset, leaderEpoch, metadata))));
        List<CommitTopicResp> resp = parseCommitResponse(version,
                OffsetCommitHandler.handle(version, body, state));
        assertEquals(1, resp.size());
        assertEquals(1, resp.get(0).partitions().size());
        return resp.get(0).partitions().get(0).error();
    }

    /** A v2+ OffsetFetch request; topics is null for the "all topics" nullable array. */
    static ByteBuffer fetchRequest(short version, String groupId, Map<String, List<Integer>> topics) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        if (topics == null) {
            w.int32(-1);
        } else {
            w.int32(topics.size());
            for (Map.Entry<String, List<Integer>> topic : topics.entrySet()) {
                w.string(topic.getKey());
                w.int32(topic.getValue().size());
                for (int index : topic.getValue()) {
                    w.int32(index);
                }
            }
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    record PartitionOffset(int index, long offset, Integer leaderEpoch, String metadata, int error) {
    }

    record TopicOffsets(String name, List<PartitionOffset> partitions) {
    }

    record FetchResp(List<TopicOffsets> topics, Integer topError) {
    }

    static FetchResp parseFetchResponse(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 3) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int topicCount = r.arrayCount();
        List<TopicOffsets> topics = new ArrayList<>(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String name = r.string();
            int partCount = r.arrayCount();
            List<PartitionOffset> parts = new ArrayList<>(partCount);
            for (int p = 0; p < partCount; p++) {
                int index = r.int32();
                long offset = r.int64();
                Integer leaderEpoch = version >= 5 ? r.int32() : null;
                String metadata = r.string();
                int error = r.int16();
                parts.add(new PartitionOffset(index, offset, leaderEpoch, metadata, error));
            }
            topics.add(new TopicOffsets(name, parts));
        }
        Integer topError = version >= 2 ? (int) r.int16() : null;
        assertEquals(0, r.remaining());
        return new FetchResp(topics, topError);
    }

    static FetchResp fetch(BrokerState state, short version, String groupId, Map<String, List<Integer>> topics) {
        return parseFetchResponse(version,
                OffsetFetchHandler.handle(version, fetchRequest(version, groupId, topics), state));
    }

    /** Joins and syncs one member so the group is STABLE at generation 1; returns the member id. */
    static String stableGroup(BrokerState state, String groupId) {
        String memberId = establish(state, groupId);
        syncBytes(state, groupId, 1, memberId, Map.of(memberId, new byte[] {1}));
        return memberId;
    }

    /** Joins one member without SyncGroup: the group is COMPLETING_REBALANCE at generation 1. */
    static String completingGroup(BrokerState state, String groupId) {
        return establish(state, groupId);
    }
}
