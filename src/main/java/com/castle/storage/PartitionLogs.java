package com.castle.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The partition logs of one broker: {@code <log.dirs>/<topic>-<partition>/}, opened
 * lazily on first use (or first produce).
 *
 * <p>The registry is the only place a topic-partition name is turned into a directory.
 * {@link PartitionLog#open} does the rest — creating a fresh partition on first sight,
 * or running startup recovery across the segments already there — so a broker restart
 * that never produced to a partition costs nothing, and one that did keeps its data.
 */
public final class PartitionLogs implements Closeable {

    /** (topic, partition) — the identity of one log directory. */
    public record Key(String topic, int partition) {
    }

    private final Path logDir;
    private final long maxSegmentBytes;
    private final int flushIntervalBatches;
    private final Map<Key, PartitionLog> logs = new ConcurrentHashMap<>();

    /** Defaults: Kafka's log.segment.bytes, and fsync per batch. */
    public PartitionLogs(Path logDir) {
        this(logDir, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, LogSegment.FLUSH_EVERY_BATCH);
    }

    /** The test seam: a smaller segment limit and a different fsync interval. */
    public PartitionLogs(Path logDir, long maxSegmentBytes, int flushIntervalBatches) {
        this.logDir = logDir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.flushIntervalBatches = flushIntervalBatches;
    }

    /** The partition's log, opening (or recovering) the directory on first touch. */
    public PartitionLog getOrCreate(String topic, int partition) throws IOException {
        Key key = new Key(topic, partition);
        PartitionLog log = logs.get(key);
        if (log != null) {
            return log;
        }
        synchronized (this) {
            log = logs.get(key);
            if (log == null) {
                log = PartitionLog.open(logDir.resolve(topic + "-" + partition),
                        maxSegmentBytes, flushIntervalBatches);
                logs.put(key, log);
            }
            return log;
        }
    }

    public Path logDir() {
        return logDir;
    }

    /** Closes every open partition log; the first I/O failure is the one rethrown. */
    @Override
    public void close() throws IOException {
        IOException first = null;
        for (PartitionLog log : logs.values()) {
            try {
                log.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
