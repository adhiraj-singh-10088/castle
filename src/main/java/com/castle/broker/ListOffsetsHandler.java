package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;
import com.castle.storage.PartitionLog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 2 — where does a partition's log start, and where does it end.
 *
 * <p>Request v1–5 (non-flexible): replica_id, isolation_level (v2+), then topics[] each
 * carrying partitions[] of (partition_index, current_leader_epoch (v4+), timestamp). Only
 * two timestamps are answered in this row: -2 (EARLIEST) and -1 (LATEST). A timestamp
 * >= 0 is out of scope and answered with the no-result shape rather than decoded records.
 *
 * <p>Response body (ListOffsetsResponse) wire order:
 * <pre>
 *   throttle_time_ms               int32     (v2+)
 *   topics[]
 *     name string, partitions[]
 *       partition_index int32, error_code int16,
 *       timestamp int64 (v1+), offset int64 (v1+),
 *       leader_epoch int32 (v4+)
 * </pre>
 */
public final class ListOffsetsHandler {

    private static final long EARLIEST = -2L;
    private static final long LATEST = -1L;

    private ListOffsetsHandler() {
    }

    private record PartitionRequest(int index, long timestamp) {
    }

    private record TopicRequest(String name, List<PartitionRequest> partitions) {
    }

    private record PartitionResult(int index, ErrorCode errorCode, long timestamp, long offset,
            int leaderEpoch) {
    }

    private record TopicResult(String name, List<PartitionResult> partitions) {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);

        r.int32();                                       // replica_id — ignored
        if (version >= 2) {
            r.int8();                                    // isolation_level — ignored (no transactions)
        }

        int topicCount = r.arrayCount();
        List<TopicRequest> requested = new ArrayList<>(Math.max(topicCount, 0));
        for (int i = 0; i < topicCount; i++) {
            String name = r.string();
            int partitionCount = r.arrayCount();
            List<PartitionRequest> partitions = new ArrayList<>(Math.max(partitionCount, 0));
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                if (version >= 4) {
                    r.int32();                           // current_leader_epoch — ignored
                }
                long timestamp = r.int64();
                partitions.add(new PartitionRequest(index, timestamp));
            }
            requested.add(new TopicRequest(name, partitions));
        }

        List<TopicResult> results = new ArrayList<>(requested.size());
        for (TopicRequest topic : requested) {
            List<PartitionResult> partitionResults = new ArrayList<>(topic.partitions().size());
            for (PartitionRequest partition : topic.partitions()) {
                partitionResults.add(lookup(state, topic.name(), partition));
            }
            results.add(new TopicResult(topic.name(), partitionResults));
        }

        ByteWriter w = new ByteWriter(256);
        Responses.throttleTime(w, version, 2);
        w.int32(results.size());
        for (TopicResult topic : results) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                w.int32(partition.index());
                w.int16(partition.errorCode().wire());
                if (version >= 1) {
                    w.int64(partition.timestamp());
                    w.int64(partition.offset());
                }
                if (version >= 4) {
                    w.int32(partition.leaderEpoch());
                }
            }
        }
        return w.toByteArray();
    }

    private static PartitionResult lookup(BrokerState state, String topicName,
            PartitionRequest partition) {
        TopicCatalog.Topic topic = topicName == null ? null : state.topics().get(topicName);
        if (topic == null || partition.index() < 0 || partition.index() >= topic.partitions()) {
            // Reference Kafka 3.9 answers the error shape with timestamp/offset/leader_epoch -1.
            return new PartitionResult(partition.index(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                    -1L, -1L, -1);
        }
        PartitionLog log;
        try {
            log = state.logs().getOrCreate(topicName, partition.index());
        } catch (IOException storageFailure) {
            return new PartitionResult(partition.index(), ErrorCode.KAFKA_STORAGE_ERROR,
                    -1L, -1L, -1);
        }

        if (partition.timestamp() == EARLIEST) {
            return new PartitionResult(partition.index(), ErrorCode.NONE, -1L,
                    log.firstOffset(), 0);
        }
        if (partition.timestamp() == LATEST) {
            return new PartitionResult(partition.index(), ErrorCode.NONE, -1L,
                    log.nextOffset(), 0);
        }
        // Timestamp search (>= 0) is not implemented yet — records stay opaque for now.
        return new PartitionResult(partition.index(), ErrorCode.NONE, -1L, -1L, 0);
    }
}
