package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.ResponseBody;
import com.castle.protocol.Responses;
import com.castle.storage.LogRange;
import com.castle.storage.PartitionLog;
import com.castle.storage.PartitionLogs;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 1 — the fetch path: send stored record batches to a consumer.
 *
 * <p>Request (v4–11): replica_id, max_wait_ms, min_bytes, max_bytes (v3+),
 * isolation_level (v4+), session_id + session_epoch (v7+), then topics[]: name and
 * partitions[]: index, current_leader_epoch (v9+), fetch_offset, log_start_offset
 * (v5+), partition_max_bytes; then forgotten_topics_data (v7+); then rack_id (v11+).
 * Every field is read in schema order even when castle ignores it, because the
 * reader is positional.
 *
 * <p>Response (v4–11): throttle_time_ms, error_code (v7+), session_id (v7), then
 * responses[]: topic, partitions[]: index, error_code, high_watermark,
 * last_stable_offset (v4+), log_start_offset (v5+), aborted_transactions (v4+),
 * preferred_read_replica (v11+), records (int32 length + raw batch bytes).
 *
 * <p>What the handler promises:
 * <ul>
 *   <li><b>Sessionless fetches.</b> Fetch sessions (KIP-227) are out of scope; every
 *       response carries session_id 0, which tells the client "no session — send the
 *       full request next time". The client handles that path natively.</li>
 *   <li><b>High watermark = log end offset.</b> With one broker and no replicas every
 *       stored batch is immediately committed, so HW = LEO and
 *       last_stable_offset = LEO (no transactions).</li>
 *   <li><b>Zero-copy records.</b> The records field points at file slices returned by
 *       {@link PartitionLog#readRange} — the response is written with
 *       {@code FileChannel.transferTo}, so records never cross the JVM heap.</li>
 *   <li><b>Bounded waits.</b> When {@code min_bytes} is not yet available and
 *       {@code max_wait_ms} is positive, the answer is a {@link DelayedResponse} on
 *       the same watch list as acks=all produce; an append to the partition wakes it
 *       early, the deadline returns whatever is there.</li>
 *   <li><b>No records before the fetch offset.</b> The batch containing
 *       {@code fetch_offset} is returned whole; the consumer filters the records
 *       before its offset, exactly as Kafka's fetch response works.</li>
 * </ul>
 *
 * <p>Error shapes pinned against reference Kafka 3.9 on 9093 (raw-frame probes,
 * 26 Dec): unknown topic / partition → error 3 with HW/LSO/log-start -1 and an
 * <i>empty</i> aborted-transactions list (count 0); fetch offset above the LEO → error
 * 1 OFFSET_OUT_OF_RANGE with the same -1 fields and a null aborted list (count -1);
 * a fetch at the LEO is a normal response with an empty records field (length 0).
 *
 * <p>Replication (Week 7): {@code replica_id} is parsed and carried on the request.
 * A follower fetch (replica_id ≥ 0) is the same request a consumer sends with that
 * one field changed, and is answered from the leader's log — a broker that does not
 * lead the partition answers NOT_LEADER_OR_FOLLOWER (6) for consumer and follower
 * fetches alike. While HW = LEO the follower and consumer caps coincide; the
 * W7 Sun 24 Jan row gives the follower the full log end offset and the consumer the
 * high watermark.
 */
public final class FetchHandler {

    private FetchHandler() {
    }

    /** One partition request after parsing. */
    private record PartitionRequest(int index, long fetchOffset, int maxBytes) {
    }

    /** One topic request after parsing. */
    private record TopicRequest(String name, List<PartitionRequest> partitions) {
    }

    /** The parsed request; version-dependent fields already consumed. */
    private record FetchRequest(int replicaId, int maxWaitMs, int minBytes, int maxBytes,
            List<TopicRequest> topics) {
    }

    /**
     * One partition of the response. {@code abortedTransactions} is the wire count:
     * -1 = null list (Kafka's shape for success and out-of-range), 0 = empty list
     * (Kafka's shape for an unknown topic as observed on 9093).
     */
    private record PartitionResult(int index, ErrorCode error, long highWatermark, long lastStableOffset,
            long logStartOffset, int abortedTransactions, LogRange range) {
    }

    private record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** A snapshot of what the log holds for this request: results plus the wait signal. */
    private record Snapshot(List<TopicResult> topics, long totalBytes, boolean anyError) {
    }

    public static FetchReply handle(short version, ByteBuffer body, BrokerState state) {
        FetchRequest request = parse(version, body);

        Snapshot immediate = snapshot(request, state);
        if (request.maxWaitMs() <= 0 || request.minBytes() <= 0 || !hasValidPartition(request, state)) {
            return new FetchReply.Answer(encode(version, immediate));
        }

        // Waits like Kafka: the response is built when at least min_bytes are
        // available (or an error exists) — re-checked on every append to a watched
        // partition — and the deadline answers with whatever the log holds then.
        DelayedResponse delayed = new DelayedResponse(request.maxWaitMs(),
                () -> {
                    Snapshot now = snapshot(request, state);
                    return now.anyError() || now.totalBytes() >= request.minBytes();
                },
                () -> encode(version, snapshot(request, state)),
                () -> encode(version, snapshot(request, state)));
        for (TopicRequest topic : request.topics()) {
            TopicCatalog.Topic catalogTopic = state.topics().get(topic.name());
            if (catalogTopic == null) {
                continue;
            }
            for (PartitionRequest part : topic.partitions()) {
                if (part.index() >= 0 && part.index() < catalogTopic.partitions()) {
                    state.delayed().watch(new PartitionLogs.Key(topic.name(), part.index()), delayed);
                }
            }
        }
        return new FetchReply.Delayed(delayed);
    }

    // ---- parse -----------------------------------------------------------------------

    private static FetchRequest parse(short version, ByteBuffer body) {
        ByteReader r = new ByteReader(body);
        int replicaId = r.int32();                      // -1 = consumer; >= 0 = follower with that broker id
        int maxWaitMs = r.int32();
        int minBytes = r.int32();
        int maxBytes = r.int32();                       // v3+: global response cap
        r.int8();                                       // isolation_level (v4+) — no transactions
        if (version >= 7) {
            r.int32();                                  // session_id — sessions out of scope
            r.int32();                                  // session_epoch
        }
        int topicCount = r.arrayCount();
        List<TopicRequest> topics = new ArrayList<>(Math.max(topicCount, 0));
        for (int t = 0; t < topicCount; t++) {
            String name = r.string();
            int partitionCount = r.arrayCount();
            List<PartitionRequest> partitions = new ArrayList<>(Math.max(partitionCount, 0));
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                if (version >= 9) {
                    r.int32();                          // current_leader_epoch — one epoch in castle
                }
                long fetchOffset = r.int64();
                if (version >= 5) {
                    r.int64();                          // log_start_offset — replica-only hint
                }
                int partitionMaxBytes = r.int32();
                partitions.add(new PartitionRequest(index, fetchOffset, partitionMaxBytes));
            }
            topics.add(new TopicRequest(name, partitions));
        }
        if (version >= 7) {
            int forgottenCount = r.arrayCount();
            for (int t = 0; t < forgottenCount; t++) {
                r.string();
                int partitionCount = r.arrayCount();
                for (int p = 0; p < partitionCount; p++) {
                    r.int32();
                }
            }
        }
        if (version >= 11) {
            r.string();                                 // rack_id — no rack awareness yet
        }
        return new FetchRequest(replicaId, maxWaitMs, minBytes, maxBytes, topics);
    }

    // ---- snapshot --------------------------------------------------------------------

    /**
     * Reads the current state of every requested partition under the partition
     * logs' own monitors. Called when the request arrives, on every watched append
     * (condition check) and at the deadline (timeout body) — it never blocks on I/O
     * beyond header reads.
     */
    private static Snapshot snapshot(FetchRequest request, BrokerState state) {
        List<TopicResult> topicResults = new ArrayList<>(request.topics().size());
        long totalBytes = 0;
        boolean anyError = false;
        long remainingBudget = Math.max(0, request.maxBytes());
        boolean dataReturned = false;
        for (TopicRequest topic : request.topics()) {
            TopicCatalog.Topic catalogTopic = state.topics().get(topic.name());
            List<PartitionResult> partitionResults = new ArrayList<>(topic.partitions().size());
            for (PartitionRequest part : topic.partitions()) {
                PartitionResult result;
                if (catalogTopic == null || part.index() < 0 || part.index() >= catalogTopic.partitions()) {
                    result = errorResult(part.index(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, true);
                } else {
                    result = fetchPartition(topic.name(), part, state, remainingBudget,
                            !dataReturned || remainingBudget > 0);
                }
                if (result.error() != ErrorCode.NONE) {
                    anyError = true;
                } else if (result.range().byteCount() > 0) {
                    totalBytes += result.range().byteCount();
                    remainingBudget -= result.range().byteCount();
                    dataReturned = true;
                }
                partitionResults.add(result);
            }
            topicResults.add(new TopicResult(topic.name(), partitionResults));
        }
        return new Snapshot(topicResults, totalBytes, anyError);
    }

    private static PartitionResult fetchPartition(String topicName, PartitionRequest part, BrokerState state,
            long remainingBudget, boolean allowData) {
        if (!state.topology().leads(state.nodeId(), topicName, part.index())) {
            // Only the leader serves fetches — consumer and follower alike. A consumer
            // that asked the wrong broker gets NOT_LEADER_OR_FOLLOWER and follows the
            // leader from its Metadata.
            return errorResult(part.index(), ErrorCode.NOT_LEADER_OR_FOLLOWER, false);
        }
        PartitionLog log;
        long first;
        long leo;
        try {
            log = state.logs().getOrCreate(topicName, part.index());
            first = log.firstOffset();
            leo = log.nextOffset();
        } catch (IOException storageFailure) {
            return errorResult(part.index(), ErrorCode.KAFKA_STORAGE_ERROR, false);
        }
        if (part.fetchOffset() < first || part.fetchOffset() > leo) {
            return errorResult(part.index(), ErrorCode.OFFSET_OUT_OF_RANGE, false);
        }
        LogRange range;
        if (part.fetchOffset() == leo || !allowData) {
            range = LogRange.empty();
        } else {
            // The partition cap is min(partition_max_bytes, what's left of max_bytes);
            // readRange still includes the first batch even when it alone exceeds the
            // cap — Kafka's progress guarantee.
            long limit = remainingBudget > 0 ? Math.min(part.maxBytes(), remainingBudget) : 0;
            try {
                range = log.readRange(part.fetchOffset(), Math.max(0, limit), leo);
            } catch (IOException storageFailure) {
                return errorResult(part.index(), ErrorCode.KAFKA_STORAGE_ERROR, false);
            }
        }
        return new PartitionResult(part.index(), ErrorCode.NONE, leo, leo, first, -1, range);
    }

    private static PartitionResult errorResult(int index, ErrorCode error, boolean emptyAbortedList) {
        return new PartitionResult(index, error, -1, -1, -1, emptyAbortedList ? 0 : -1, LogRange.empty());
    }

    private static boolean hasValidPartition(FetchRequest request, BrokerState state) {
        for (TopicRequest topic : request.topics()) {
            TopicCatalog.Topic catalogTopic = state.topics().get(topic.name());
            if (catalogTopic == null) {
                continue;
            }
            for (PartitionRequest part : topic.partitions()) {
                if (part.index() >= 0 && part.index() < catalogTopic.partitions()) {
                    return true;
                }
            }
        }
        return false;
    }

    // ---- encode ----------------------------------------------------------------------

    /**
     * Builds the response body as a list of parts: fixed fields as bytes, and each
     * partition's record bytes as file slices from the log files, in wire order.
     */
    private static ResponseBody encode(short version, Snapshot snapshot) {
        ResponseBody body = ResponseBody.empty();
        ByteWriter w = new ByteWriter(128);
        Responses.throttleTime(w, version, 1);
        if (version >= 7) {
            w.int16(ErrorCode.NONE.wire());             // top-level error_code
            w.int32(0);                                 // session_id: no fetch session
        }
        w.int32(snapshot.topics().size());
        for (TopicResult topic : snapshot.topics()) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartitionResult part : topic.partitions()) {
                w.int32(part.index());
                w.int16(part.error().wire());
                w.int64(part.highWatermark());
                w.int64(part.lastStableOffset());       // v4+
                if (version >= 5) {
                    w.int64(part.logStartOffset());
                }
                w.int32(part.abortedTransactions());    // v4+: -1 null, 0 empty
                if (version >= 11) {
                    w.int32(-1);                        // preferred_read_replica: consumer fetch
                }
                w.int32((int) part.range().byteCount()); // records: int32 length
                if (part.range().byteCount() > 0) {
                    body.bytes(w.toByteArray());
                    w = new ByteWriter(64);
                    for (LogRange.Slice slice : part.range().slices()) {
                        body.file(slice.channel(), slice.position(), slice.length());
                    }
                }
            }
        }
        body.bytes(w.toByteArray());
        return body;
    }
}
