package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 19 — the admin CLI's "make me a topic".
 *
 * <p>Request (v4): a list of topics, each with a name, a partition count, a replication factor,
 * optional replica assignments and optional config entries, then a timeout and a validate_only
 * flag. Everything except name and partition count is accepted and ignored for now — configs
 * arrive in Week 4's storage work.
 *
 * <p>Response (v4): throttle_time_ms (v2+), then per topic a name, an error code, and an
 * error message (v1+, nullable). Error 36 means the topic already exists.
 */
public final class CreateTopicsHandler {

    private CreateTopicsHandler() {
    }

    private record Requested(String name, int partitions, short replicationFactor) {
    }

    private record Result(String name, ErrorCode errorCode, String errorMessage) {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);

        int topicCount = r.arrayCount();
        List<Requested> requested = new ArrayList<>(Math.max(topicCount, 0));
        for (int i = 0; i < topicCount; i++) {
            String name = r.string();
            int partitions = r.int32();
            short replicationFactor = r.int16();

            int assignments = r.arrayCount();
            for (int a = 0; a < assignments; a++) {
                r.int32();                               // partition index
                int brokerCount = r.arrayCount();
                for (int b = 0; b < brokerCount; b++) {
                    r.int32();                           // broker id
                }
            }

            int configs = r.arrayCount();
            for (int c = 0; c < configs; c++) {
                r.string();                              // config name
                r.string();                              // config value (nullable)
            }

            requested.add(new Requested(name, partitions, replicationFactor));
        }
        r.int32();                                       // timeout_ms
        boolean validateOnly = version >= 1 && r.bool();

        List<Result> results = new ArrayList<>(requested.size());
        for (Requested topic : requested) {
            results.add(create(state, topic, validateOnly));
        }

        ByteWriter w = new ByteWriter();
        Responses.throttleTime(w, version, 2);
        w.int32(results.size());
        for (Result result : results) {
            w.string(result.name());
            w.int16(result.errorCode().wire());
            if (version >= 1) {
                w.string(result.errorMessage());
            }
        }
        return w.toByteArray();
    }

    private static Result create(BrokerState state, Requested topic, boolean validateOnly) {
        if (state.topics().get(topic.name()) != null) {
            return new Result(topic.name(), ErrorCode.TOPIC_ALREADY_EXISTS,
                    "Topic '" + topic.name() + "' already exists.");
        }
        if (topic.partitions() == 0 || topic.partitions() < -1) {
            return new Result(topic.name(), ErrorCode.INVALID_PARTITIONS,
                    "Number of partitions must be larger than 0.");
        }
        if (topic.replicationFactor() != 1 && topic.replicationFactor() != -1) {
            // Replica assignment is static (cluster.properties): with no controller there is
            // nobody to place replicas, so CreateTopics only makes single-replica topics.
            return new Result(topic.name(), ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Replication factor must be 1: castle assigns replicas statically (cluster.properties).");
        }
        if (!validateOnly) {
            int partitions = topic.partitions() == -1
                    ? state.topics().defaultPartitions()
                    : topic.partitions();
            state.topics().create(topic.name(), partitions);
        }
        return new Result(topic.name(), ErrorCode.NONE, null);
    }
}
