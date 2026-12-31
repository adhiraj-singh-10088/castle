package com.castle.storage;

import com.castle.record.DefaultRecord;
import com.castle.record.RecordBatch;
import com.castle.record.RecordBatchWriter;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.stream.Stream;

/**
 * The offsets log: castle's {@code __consumer_offsets}-style compacted log, where
 * OffsetCommit writes committed consumer offsets and startup replays them back.
 *
 * <p><b>It is a real record log, not a private file format.</b> Entries are magic-2
 * record batches in {@code <log.dirs>/__consumer_offsets-0/00000000000000000000.log},
 * written through {@link RecordBatchWriter} and validated by the same
 * {@link LogSegment} recovery walk as a user topic: every batch's CRC-32C is checked,
 * a torn trailing batch is truncated on open, the next append continues the offset
 * sequence. The broker is the producer of this internal topic (Kafka's
 * GroupMetadataManager is the producer of {@code __consumer_offsets}), which is why
 * the record writer lives in src/main. {@code kafka-dump-log.sh} can read the file.
 *
 * <p><b>Compaction.</b> A compacted topic keeps only the latest value for each key.
 * Kafka runs a cleaner continuously; castle compacts on startup ({@link #compact()}):
 * replay the log, keep the last entry per key (byte-identical keys), and if that
 * dropped anything, rewrite the log through a temporary segment and atomically rename
 * it over the old one — a crash before the rename leaves the old log intact, a crash
 * after it leaves the compacted log. After a compaction the log holds one record per
 * key, so its size is the number of live commits, not the number of commits ever made.
 *
 * <p><b>Why one partition.</b> Kafka hashes group ids across 50 offsets partitions to
 * spread commits over brokers. Castle is one broker; one partition is enough, and the
 * directory is named like any topic partition ({@code __consumer_offsets-0}).
 *
 * <p>The storage layer stores opaque key and value bytes; the broker's
 * {@code OffsetStore} owns their meaning (group/topic/partition and offset/metadata).
 */
public final class OffsetsLog implements Closeable {

    /** The internal topic's name; {@code <log.dirs>/__consumer_offsets-0/} holds the log. */
    public static final String TOPIC = "__consumer_offsets";
    public static final int PARTITION = 0;

    /** Records per compacted batch: a rewritten log splits large maps into several batches. */
    private static final int COMPACT_BATCH_RECORDS = 1024;

    /** One key/value entry as stored: both are opaque bytes at this layer. */
    public record Entry(byte[] key, byte[] value) {
    }

    /**
     * The rename step of compaction. It is a seam so a test can make the move fail and
     * exercise the cleanup path; production always uses one atomic rename.
     */
    @FunctionalInterface
    interface Rename {
        void move(Path source, Path target) throws IOException;
    }

    private static final Rename ATOMIC_MOVE = (source, target) ->
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

    private final Path dir;
    private final Rename rename;
    private LogSegment segment;

    private OffsetsLog(Path dir, LogSegment segment, Rename rename) {
        this.dir = dir;
        this.segment = segment;
        this.rename = rename;
    }

    /**
     * Opens (or creates) the offsets log under {@code logDir}. An existing log is
     * recovered by {@link LogSegment#open}: CRC-checked, offset-continuous, with a torn
     * trailing batch truncated.
     */
    public static OffsetsLog open(Path logDir) throws IOException {
        return open(logDir, ATOMIC_MOVE);
    }

    /** The test seam: the same open with the compaction rename replaced. */
    static OffsetsLog open(Path logDir, Rename rename) throws IOException {
        Path dir = logDir.resolve(TOPIC + "-" + PARTITION);
        Files.createDirectories(dir);
        Path logFile = dir.resolve(LogSegment.fileName(0, ".log"));
        LogSegment segment = Files.exists(logFile)
                ? LogSegment.open(dir, 0, true, LogSegment.FLUSH_EVERY_BATCH)
                : LogSegment.create(dir, 0, LogSegment.FLUSH_EVERY_BATCH);
        return new OffsetsLog(dir, segment, rename);
    }

    /**
     * Every entry in log order — the slow path, run once at startup to rebuild the
     * in-memory map. Decodes the record bodies (unlike the data write path): this is
     * the broker replaying its own internal topic, not serving producer data.
     */
    public synchronized List<Entry> replay() throws IOException {
        List<Entry> entries = new ArrayList<>();
        long offset = segment.baseOffset();
        while (offset < segment.nextOffset()) {
            RecordBatch batch = segment.read(offset);
            for (DefaultRecord record : batch.records()) {
                entries.add(new Entry(record.key(), record.value()));
            }
            offset = batch.lastOffset() + 1;
        }
        return entries;
    }

    /**
     * Appends one entry as a one-record batch and forces it to disk (the per-batch
     * fsync policy): an OffsetCommit acknowledged after this returns survives a crash.
     * The key is never null — a compacted log is keyed by definition.
     */
    public synchronized void append(byte[] key, byte[] value) throws IOException {
        if (key == null) {
            throw new IllegalArgumentException("an offsets log entry needs a key");
        }
        segment.append(RecordBatchWriter.single(System.currentTimeMillis(), key, value));
    }

    /**
     * Compacts the log: keeps the last entry per key and, if any duplicate key was
     * dropped, rewrites the log to one record per key (the startup compaction).
     * Returns the number of entries kept; a log that already has one entry per key is
     * left untouched.
     */
    public synchronized int compact() throws IOException {
        List<Entry> all = replay();
        LinkedHashMap<ByteBuffer, Entry> latest = new LinkedHashMap<>();
        for (Entry entry : all) {
            latest.put(ByteBuffer.wrap(entry.key()), entry);
        }
        if (latest.size() == all.size()) {
            return latest.size();
        }
        rewrite(latest.values());
        return latest.size();
    }

    /**
     * Rewrites the log with exactly {@code entries} (one record per key), crash-safely:
     * the compacted segment is built and fsynced in a temporary directory, then renamed
     * over the live log in one atomic move. Until that rename the old log is intact; a
     * crash right after it leaves only the compacted log.
     *
     * <p>The temp directory is scratch in every outcome and is always removed: renamed
     * away on success, left whole when the move fails (the old log is then reopened and
     * intact), half-built when the write throws. A crash — no finally block at all —
     * leaves it behind; the next compaction deletes it before rebuilding.
     */
    private void rewrite(Collection<Entry> entries) throws IOException {
        Path tmpDir = dir.resolve("compaction");
        deleteRecursively(tmpDir);
        Files.createDirectories(tmpDir);
        Path tmpLog = tmpDir.resolve(LogSegment.fileName(0, ".log"));
        Path liveLog = dir.resolve(LogSegment.fileName(0, ".log"));
        try {
            LogSegment compacted = LogSegment.create(tmpDir, 0, LogSegment.FLUSH_EVERY_BATCH);
            try {
                long timestamp = System.currentTimeMillis();
                List<RecordBatchWriter.Record> chunk = new ArrayList<>();
                for (Entry entry : entries) {
                    chunk.add(new RecordBatchWriter.Record(entry.key(), entry.value()));
                    if (chunk.size() == COMPACT_BATCH_RECORDS) {
                        compacted.append(RecordBatchWriter.batch(timestamp, chunk));
                        chunk.clear();
                    }
                }
                if (!chunk.isEmpty()) {
                    compacted.append(RecordBatchWriter.batch(timestamp, chunk));
                }
                compacted.force();
            } finally {
                compacted.close();
            }
            segment.close();
            IOException failure = null;
            try {
                rename.move(tmpLog, liveLog);
            } catch (IOException moveFailure) {
                failure = moveFailure;
            }
            try {
                // Reopen whatever the directory now holds (the old log if the move failed,
                // the compacted one if it succeeded). The index is derived state: delete
                // the stale one so the open rebuilds it from the new bytes.
                Files.deleteIfExists(dir.resolve(LogSegment.fileName(0, ".index")));
                segment = LogSegment.open(dir, 0, true, LogSegment.FLUSH_EVERY_BATCH);
            } catch (IOException reopenFailure) {
                if (failure != null) {
                    failure.addSuppressed(reopenFailure);
                } else {
                    failure = reopenFailure;
                }
            }
            if (failure != null) {
                throw failure;
            }
        } finally {
            deleteRecursively(tmpDir);
        }
    }

    /** Removes a directory tree, best effort — a leftover temp dir is deleted on the next compaction anyway. */
    private static void deleteRecursively(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // Best effort cleanup; the live log is the source of truth.
                }
            });
        } catch (IOException ignored) {
            // Best effort cleanup; the live log is the source of truth.
        }
    }

    /** Batches currently in the log — one per append until {@link #compact()} rewrites. */
    public synchronized int batchCount() throws IOException {
        int batches = 0;
        long offset = segment.baseOffset();
        while (offset < segment.nextOffset()) {
            RecordBatch batch = segment.read(offset);
            batches++;
            offset = batch.lastOffset() + 1;
        }
        return batches;
    }

    /** Records currently in the log: equals the log's next offset (every record is one offset). */
    public synchronized long recordCount() {
        return segment.nextOffset();
    }

    public synchronized long byteSize() {
        return segment.sizeInBytes();
    }

    public Path dir() {
        return dir;
    }

    @Override
    public synchronized void close() throws IOException {
        segment.close();
    }
}
