package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.ResponseBody;
import com.castle.protocol.Responses;
import com.castle.record.RecordBatch;
import com.castle.storage.PartitionLog;
import com.castle.storage.PartitionLogs;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * API key 0 — the produce path: append record batches to the partition logs.
 *
 * <p>Request (v3–8): transactional_id (nullable string), acks (int16), timeout_ms
 * (int32), then topics[]: name and partitions[]: index plus records — a nullable
 * bytes field holding one or more complete magic-2 record batches. v4–v8 add nothing
 * to the request; the version differences all sit in the response.
 *
 * <p>Response (v3–8), per requested partition, in request order:
 * <pre>
 *   index                 int32
 *   error_code            int16
 *   base_offset           int64   the offset assigned to the batch's first record
 *   log_append_time_ms    int64   (v2+)  always -1: CreateTime, castle has no LogAppendTime
 *   log_start_offset      int64   (v5+)
 *   record_errors[]       (v8+)   empty: castle reports whole-batch errors only
 *   error_message         string  (v8+, nullable)
 * </pre>
 * then throttle_time_ms (v1+) — at the END of the body. Produce is the one response
 * castle speaks where the throttle field is a postlude, not a prelude.
 *
 * <p>What the handler promises:
 * <ul>
 *   <li>every partition entry is validated before anything is appended, so a request
 *       carrying a bad batch or a bad partition leaves every log untouched;</li>
 *   <li>the broker never decodes a record: batches are split by batchLength, checked
 *       for magic and CRC-32C, and stored verbatim;</li>
 *   <li>acks=0 — accepted, and no response exists on the wire;</li>
 *   <li>acks=1 — answered once appended to the leader's log (fsynced per batch);</li>
 *   <li>acks=-1 — answered when the batch is durable, through {@link DelayedResponse}.</li>
 * </ul>
 *
 * <p>Error shapes and field values are pinned against reference Kafka 3.9 on 9093
 * (raw-frame probes, 24 Dec): an error partition carries base_offset -1 and
 * log_start_offset -1, record_errors is empty and error_message is null; unknown
 * topic and corrupt batch come back as 3 and 2, an acks value other than -1/0/1 as
 * 21 INVALID_REQUIRED_ACKS per partition.
 */
public final class ProduceHandler {

    private ProduceHandler() {
    }

    /** One partition entry after parsing: its index and raw records bytes. */
    private record PartitionInput(int index, byte[] records, boolean unreadable) {
    }

    /** One topic entry after parsing: the name and its partition entries in order. */
    private record TopicInput(String name, List<PartitionInput> partitions) {
    }

    /** One validated batch: the bytes to append and the offset span its header claims. */
    private record ValidatedBatch(byte[] bytes, int lastOffsetDelta) {
    }

    /** One partition of the response. Error entries carry baseOffset -1, logStartOffset -1. */
    private record PartitionResult(int index, ErrorCode error, long baseOffset, long logStartOffset) {
        static PartitionResult failure(int index, ErrorCode error) {
            return new PartitionResult(index, error, -1, -1);
        }
    }

    /** One topic group of the response. */
    private record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** A successfully appended partition whose acks=-1 acknowledgement waits on durability. */
    private record Waiting(PartitionLogs.Key key, PartitionLog log, long requiredOffset) {
    }

    public static ProduceReply handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);

        r.string();                                    // transactional_id — transactions are out of scope
        short acks = r.int16();
        int timeoutMs = r.int32();

        // ---- parse: every partition entry first, before any append touches disk ----
        int topicCount = r.arrayCount();
        List<TopicInput> topics = new ArrayList<>(Math.max(topicCount, 0));
        boolean restUnreadable = false;
        for (int t = 0; t < topicCount && !restUnreadable; t++) {
            String topicName = r.string();
            int partitionCount = r.arrayCount();
            List<PartitionInput> partitions = new ArrayList<>(Math.max(partitionCount, 0));
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                int recordsLength = r.int32();
                if (recordsLength == -1) {
                    partitions.add(new PartitionInput(index, null, false));
                } else if (recordsLength < 0 || recordsLength > r.remaining()) {
                    // The length field lies about the bytes that follow: where the next
                    // partition's fields begin is unknowable, so the walk stops here.
                    partitions.add(new PartitionInput(index, null, true));
                    restUnreadable = true;
                    break;
                } else {
                    partitions.add(new PartitionInput(index, r.bytes(recordsLength), false));
                }
            }
            topics.add(new TopicInput(topicName, partitions));
        }

        boolean validAcks = acks == 0 || acks == 1 || acks == -1;

        List<TopicResult> results = new ArrayList<>(topics.size());
        List<Waiting> waiting = new ArrayList<>();
        for (TopicInput topic : topics) {
            TopicCatalog.Topic catalogTopic = state.topics().get(topic.name());
            List<PartitionResult> partitionResults = new ArrayList<>(topic.partitions().size());
            for (PartitionInput partition : topic.partitions()) {
                partitionResults.add(produce(state, topic.name(), catalogTopic, partition, validAcks, acks, waiting));
            }
            results.add(new TopicResult(topic.name(), partitionResults));
        }

        if (acks == 0) {
            return new ProduceReply.Silent();
        }
        byte[] successBody = encode(version, results);
        if (acks != -1 || waiting.isEmpty()) {
            return new ProduceReply.Answer(successBody);
        }

        // acks=-1: hold the response until every appended batch is durable. The
        // condition is re-checked at registration and on every later append to these
        // partitions (DelayedOperations), and the wait is bounded by the request's
        // own timeout_ms — expiry answers REQUEST_TIMED_OUT for the partitions that
        // were still waiting, keeping errors that were already known.
        List<TopicResult> timedOut = timeoutResults(results);
        DelayedResponse delayed = new DelayedResponse(timeoutMs,
                () -> {
                    for (Waiting w : waiting) {
                        if (w.log().durableOffset() < w.requiredOffset()) {
                            return false;
                        }
                    }
                    return true;
                },
                () -> ResponseBody.of(successBody),
                () -> ResponseBody.of(encode(version, timedOut)));
        for (Waiting w : waiting) {
            state.delayed().watch(w.key(), delayed);
        }
        return new ProduceReply.Delayed(delayed);
    }

    private static PartitionResult produce(BrokerState state, String topicName, TopicCatalog.Topic catalogTopic,
            PartitionInput partition, boolean validAcks, short acks, List<Waiting> waiting) {
        int index = partition.index();
        if (!validAcks) {
            return PartitionResult.failure(index, ErrorCode.INVALID_REQUIRED_ACKS);
        }
        if (catalogTopic == null || index < 0 || index >= catalogTopic.partitions()) {
            return PartitionResult.failure(index, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        if (!state.topology().leads(state.nodeId(), topicName, index)) {
            // Kafka's rule for a replicated partition: only the leader appends. A client
            // that reached the wrong broker learns the leader from Metadata and retries
            // there (NOT_LEADER_OR_FOLLOWER is retriable).
            return PartitionResult.failure(index, ErrorCode.NOT_LEADER_OR_FOLLOWER);
        }
        if (partition.unreadable()) {
            return PartitionResult.failure(index, ErrorCode.CORRUPT_MESSAGE);
        }
        List<ValidatedBatch> batches;
        try {
            batches = validate(partition.records());
        } catch (IOException corrupt) {
            return PartitionResult.failure(index, ErrorCode.CORRUPT_MESSAGE);
        }

        PartitionLog log;
        long baseOffset = -1;
        long lastOffset = -1;
        try {
            log = state.logs().getOrCreate(topicName, index);
            for (ValidatedBatch batch : batches) {
                long assigned = log.append(batch.bytes());
                if (baseOffset < 0) {
                    baseOffset = assigned;
                }
                lastOffset = assigned + batch.lastOffsetDelta();
            }
        } catch (IOException storageFailure) {
            // kafka-storage-error 56: Kafka's retriable answer for a log that could not
            // take the append (the request itself was valid — nothing to blame it for).
            return PartitionResult.failure(index, ErrorCode.KAFKA_STORAGE_ERROR);
        }
        PartitionLogs.Key key = new PartitionLogs.Key(topicName, index);
        state.delayed().maybeComplete(key);
        if (acks == -1) {
            waiting.add(new Waiting(key, log, lastOffset + 1));
        }
        return new PartitionResult(index, ErrorCode.NONE, baseOffset, log.firstOffset());
    }

    /**
     * Splits a records field into complete batches and validates each one at the
     * write-path boundary: parse the header, check magic and lengths, verify CRC-32C.
     * Only the batch header is read — no record is decoded — and nothing touches disk
     * here, so a request carrying a bad batch never leaves a partial write behind.
     */
    private static List<ValidatedBatch> validate(byte[] records) throws IOException {
        if (records == null || records.length == 0) {
            throw new IOException("records field is null or empty");
        }
        List<ValidatedBatch> batches = new ArrayList<>();
        ByteBuffer buffer = ByteBuffer.wrap(records);
        while (buffer.hasRemaining()) {
            int start = buffer.position();
            RecordBatch batch = RecordBatch.parse(buffer);
            if (batch.recordCount() < 1) {
                throw new IOException("batch at " + start + " has no records");
            }
            if (batch.lastOffsetDelta() < 0) {
                throw new IOException("batch at " + start + " has a negative lastOffsetDelta");
            }
            if (!batch.verifyCrc()) {
                throw new IOException("batch at " + start + " failed CRC-32C");
            }
            byte[] bytes = Arrays.copyOfRange(records, start, buffer.position());
            batches.add(new ValidatedBatch(bytes, batch.lastOffsetDelta()));
        }
        return batches;
    }

    /** The timeout body: every partition that was still waiting becomes REQUEST_TIMED_OUT. */
    private static List<TopicResult> timeoutResults(List<TopicResult> results) {
        List<TopicResult> out = new ArrayList<>(results.size());
        for (TopicResult topic : results) {
            List<PartitionResult> parts = new ArrayList<>(topic.partitions().size());
            for (PartitionResult part : topic.partitions()) {
                parts.add(part.error() == ErrorCode.NONE
                        ? PartitionResult.failure(part.index(), ErrorCode.REQUEST_TIMED_OUT)
                        : part);
            }
            out.add(new TopicResult(topic.name(), parts));
        }
        return out;
    }

    private static byte[] encode(short version, List<TopicResult> results) {
        ByteWriter w = new ByteWriter(64);
        w.int32(results.size());
        for (TopicResult topic : results) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartitionResult part : topic.partitions()) {
                w.int32(part.index());
                w.int16(part.error().wire());
                w.int64(part.baseOffset());
                w.int64(-1);                            // log_append_time_ms (v2+): CreateTime
                if (version >= 5) {
                    w.int64(part.logStartOffset());
                }
                if (version >= 8) {
                    w.int32(0);                         // record_errors: [] — whole-batch errors only
                    w.string(null);                     // error_message
                }
            }
        }
        Responses.throttleTime(w, version, 1);          // Produce's throttle sits after the array
        return w.toByteArray();
    }
}
