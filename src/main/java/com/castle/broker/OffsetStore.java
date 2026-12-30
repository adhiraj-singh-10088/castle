package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.storage.OffsetsLog;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The offset manager: committed consumer offsets, keyed by group, topic and partition,
 * kept in memory and persisted to the {@code __consumer_offsets}-style log
 * ({@link OffsetsLog}).
 *
 * <p><b>Durable state is the offsets log, nothing else.</b> Every commit appends one
 * record and returns only after the log fsyncs it (the per-batch policy), so an
 * acknowledged OffsetCommit survives a broker crash or restart. On startup the log is
 * replayed into the map and compacted (one record per key), and {@code OffsetFetch}
 * answers from the map — a consumer that had committed offset 30 before a broker
 * restart is told 30 after it, so it resumes where it stopped.
 *
 * <p><b>What survives and what does not.</b> Only offsets and their metadata are
 * durable. Group membership, generation and assignments stay in memory (Week 5) —
 * after a restart consumers rejoin and re-establish them, as they would after any
 * coordinator failover; their committed positions are what must not be lost.
 *
 * <p><b>Key and value encoding</b> (this is the broker's own internal topic, so the
 * record key/value bytes are castle's own layout — explicit and versioned by nobody
 * because only castle reads them):
 * <pre>
 *   key   = string group_id | string topic | int32 partition
 *   value = int64 offset | int32 leader_epoch | string metadata (nullable) | int64 commit_timestamp
 * </pre>
 * {@code metadata} is stored non-null with null normalised to "" — Kafka's answer to
 * OffsetFetch for a null commit metadata, pinned on 9093 (30 Dec).
 */
public final class OffsetStore implements Closeable {

    /** One committed position. {@code metadata} is never null; {@code leaderEpoch} -1 when absent. */
    public record CommittedOffset(long offset, int leaderEpoch, String metadata, long commitTimestamp) {
    }

    /** The lookup key inside one group. */
    public record TopicPartition(String topic, int partition) {
    }

    private final OffsetsLog log;
    private final Map<GroupTopicPartition, CommittedOffset> commits = new LinkedHashMap<>();

    private record GroupTopicPartition(String groupId, String topic, int partition) {
    }

    /** Opens the offsets log under {@code logDir}, replays it, and compacts it. */
    public static OffsetStore open(Path logDir) throws IOException {
        OffsetsLog log = OffsetsLog.open(logDir);
        try {
            OffsetStore store = new OffsetStore(log);
            store.load();
            log.compact();
            return store;
        } catch (IOException | RuntimeException e) {
            log.close();
            throw e;
        }
    }

    private OffsetStore(OffsetsLog log) {
        this.log = log;
    }

    private void load() throws IOException {
        for (OffsetsLog.Entry entry : log.replay()) {
            decodeAndPut(entry.key(), entry.value());
        }
    }

    /**
     * Records a committed offset for (group, topic, partition): appends to the log
     * (fsynced before returning), then updates the in-memory map. A later commit for
     * the same key replaces the earlier one; the old record stays in the log until the
     * next compaction drops it.
     */
    public synchronized void commit(String groupId, String topic, int partition, long offset,
            int leaderEpoch, String metadata) throws IOException {
        CommittedOffset committed = new CommittedOffset(offset, leaderEpoch,
                metadata == null ? "" : metadata, System.currentTimeMillis());
        byte[] key = encodeKey(groupId, topic, partition);
        byte[] value = encodeValue(committed);
        log.append(key, value);
        commits.put(new GroupTopicPartition(groupId, topic, partition), committed);
    }

    /** Every committed offset the group has, in insertion order — an immutable snapshot. */
    public synchronized Map<TopicPartition, CommittedOffset> offsets(String groupId) {
        Map<TopicPartition, CommittedOffset> out = new LinkedHashMap<>();
        for (Map.Entry<GroupTopicPartition, CommittedOffset> entry : commits.entrySet()) {
            GroupTopicPartition key = entry.getKey();
            if (key.groupId().equals(groupId)) {
                out.put(new TopicPartition(key.topic(), key.partition()), entry.getValue());
            }
        }
        return out;
    }

    /** Number of live commits across all groups (test/tooling accessor). */
    public synchronized int size() {
        return commits.size();
    }

    private void decodeAndPut(byte[] keyBytes, byte[] valueBytes) throws IOException {
        ByteReader key = new ByteReader(ByteBuffer.wrap(keyBytes));
        String groupId = key.string();
        String topic = key.string();
        int partition = key.int32();
        if (groupId == null || topic == null || key.remaining() != 0) {
            throw new IOException("malformed offsets log key");
        }
        ByteReader value = new ByteReader(ByteBuffer.wrap(valueBytes));
        long offset = value.int64();
        int leaderEpoch = value.int32();
        String metadata = value.string();
        long commitTimestamp = value.int64();
        if (metadata == null || value.remaining() != 0) {
            throw new IOException("malformed offsets log value for " + groupId + "/" + topic + "-" + partition);
        }
        commits.put(new GroupTopicPartition(groupId, topic, partition),
                new CommittedOffset(offset, leaderEpoch, metadata, commitTimestamp));
    }

    private static byte[] encodeKey(String groupId, String topic, int partition) {
        return new ByteWriter(32).string(groupId).string(topic).int32(partition).toByteArray();
    }

    private static byte[] encodeValue(CommittedOffset committed) {
        return new ByteWriter(48)
                .int64(committed.offset())
                .int32(committed.leaderEpoch())
                .string(committed.metadata())
                .int64(committed.commitTimestamp())
                .toByteArray();
    }

    @Override
    public synchronized void close() throws IOException {
        log.close();
    }
}
