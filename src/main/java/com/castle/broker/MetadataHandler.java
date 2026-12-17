package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCodes;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 3 — who the brokers are, who leads each partition, and which topics exist.
 *
 * <p>A Metadata request names a set of topics, or sends a null array for "all of them". If a
 * named topic does not exist and the request set {@code allow_auto_topic_creation}, the broker
 * creates it on the spot; otherwise the topic comes back with error 3 (UNKNOWN_TOPIC_OR_PARTITION)
 * and no partitions.
 *
 * <p>Response body (MetadataResponse), in v8 wire order:
 * <pre>
 *   throttle_time_ms               int32     (v3+)
 *   brokers[]                      int32     (node_id, host, port, rack[v1+])
 *   cluster_id                     string    (v2+, nullable)
 *   controller_id                  int32     (v1+)
 *   topics[]                       ...
 *     error_code int16, name string, is_internal bool (v1+), partitions[]:
 *       error_code int16, partition_index int32, leader_id int32,
 *       leader_epoch int32 (v7+), replica_nodes[]int32, isr_nodes[]int32,
 *       offline_replicas[]int32 (v5+)
 *     topic_authorized_operations  int32     (v8+)
 *   cluster_authorized_operations  int32     (v8+)
 * </pre>
 */
public final class MetadataHandler {

    private MetadataHandler() {
    }

    private record TopicEntry(String name, TopicCatalog.Topic topic, short errorCode) {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);

        int topicCount = r.arrayCount();
        List<String> requested = null;                   // null array means "all topics"
        if (topicCount >= 0) {
            requested = new ArrayList<>(topicCount);
            for (int i = 0; i < topicCount; i++) {
                requested.add(r.string());
            }
        }
        boolean allowAutoCreate = version >= 4 && r.bool();
        if (version >= 8) {
            r.bool();                                    // include_cluster_authorized_operations
            r.bool();                                    // include_topic_authorized_operations
        }

        List<TopicEntry> entries = new ArrayList<>();
        if (requested == null) {
            for (TopicCatalog.Topic topic : state.topics().all()) {
                entries.add(new TopicEntry(topic.name(), topic, ErrorCodes.NONE));
            }
        } else {
            for (String name : requested) {
                if (name == null) {
                    continue;
                }
                TopicCatalog.Topic topic = state.topics().get(name);
                if (topic == null && allowAutoCreate) {
                    topic = state.topics().getOrCreate(name);
                }
                entries.add(topic == null
                        ? new TopicEntry(name, null, ErrorCodes.UNKNOWN_TOPIC_OR_PARTITION)
                        : new TopicEntry(name, topic, ErrorCodes.NONE));
            }
        }

        ByteWriter w = new ByteWriter(256);
        if (version >= 3) {
            w.int32(0);                                  // throttle_time_ms
        }
        w.int32(1);                                      // brokers: one — us
        w.int32(state.nodeId());
        w.string(state.host());
        w.int32(state.port());
        if (version >= 1) {
            w.string(null);                              // rack: unset
        }
        if (version >= 2) {
            w.string(state.clusterId());
        }
        if (version >= 1) {
            w.int32(state.nodeId());                     // controller: us
        }
        w.int32(entries.size());
        for (TopicEntry entry : entries) {
            w.int16(entry.errorCode());
            w.string(entry.name());
            if (version >= 1) {
                w.bool(false);                           // is_internal
            }
            int partitions = entry.topic() == null ? 0 : entry.topic().partitions();
            w.int32(partitions);
            for (int p = 0; p < partitions; p++) {
                w.int16(ErrorCodes.NONE);                // partition error code
                w.int32(p);                              // partition index
                w.int32(state.nodeId());                 // leader
                if (version >= 7) {
                    w.int32(0);                          // leader epoch
                }
                w.int32(1).int32(state.nodeId());        // replica nodes: [us]
                w.int32(1).int32(state.nodeId());        // isr nodes: [us]
                if (version >= 5) {
                    w.int32(0);                          // offline replicas: []
                }
            }
            if (version >= 8) {
                w.int32(Integer.MIN_VALUE);              // topic_authorized_operations: not requested
            }
        }
        if (version >= 8) {
            w.int32(Integer.MIN_VALUE);                  // cluster_authorized_operations: not requested
        }
        return w.toByteArray();
    }
}
