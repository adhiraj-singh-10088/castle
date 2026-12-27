package com.castle.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.castle.record.RecordBatch;

/**
 * One partition's log: the {@code <topic>-<partition>/} directory, its segments, the
 * rolling rule, and startup recovery across them.
 *
 * <p>Segments roll by size (Kafka's {@code log.segment.bytes}): once the active segment
 * reaches the limit the next append starts a new segment whose base offset is the
 * partition's next offset. Reads go to the segment whose base offset is the greatest
 * one at or below the requested offset — a TreeMap floor lookup, then the segment's
 * own index and scan.
 *
 * <p>On open every segment file is replayed. Segments before the last one were only
 * ever rolled while complete, so they must replay cleanly; the last segment is
 * recovery territory — a torn trailing batch is truncated at its start offset
 * (see docs/03-write-path.md), never acknowledged as a phantom record.
 *
 * <p><b>One monitor per partition.</b> Connections run on their own virtual threads,
 * so two producers can append to the same partition at the same time. The public
 * methods are synchronized on this instance — Kafka's per-log append lock in
 * miniature — so a batch's offset assignment, file write and index entry never
 * interleave with another append, and a reader never sees the index mid-mutation.
 */
public final class PartitionLog implements Closeable {

    /** Kafka's log.segment.bytes default. */
    public static final long DEFAULT_MAX_SEGMENT_BYTES = 1024L * 1024 * 1024;

    private static final Pattern LOG_FILE = Pattern.compile("(\\d{20})\\.log");

    private final Path dir;
    private final long maxSegmentBytes;
    private final int flushIntervalBatches;
    private final TreeMap<Long, LogSegment> segments = new TreeMap<>();
    private LogSegment active;

    private PartitionLog(Path dir, long maxSegmentBytes, int flushIntervalBatches) {
        this.dir = dir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.flushIntervalBatches = flushIntervalBatches;
    }

    /** A fresh, empty partition directory. Refuses to clobber existing segments. */
    public static PartitionLog create(Path dir, long maxSegmentBytes, int flushIntervalBatches) throws IOException {
        Files.createDirectories(dir);
        if (!listSegmentBases(dir).isEmpty()) {
            throw new IOException("partition directory " + dir + " already holds segments");
        }
        PartitionLog log = new PartitionLog(dir, maxSegmentBytes, flushIntervalBatches);
        log.rollTo(0);
        return log;
    }

    /**
     * Opens an existing partition (or starts fresh when the directory holds no
     * segments) and runs recovery: every earlier segment must replay clean; the last
     * segment may carry a torn trailing batch, which is truncated.
     */
    public static PartitionLog open(Path dir, long maxSegmentBytes, int flushIntervalBatches) throws IOException {
        Files.createDirectories(dir);
        java.util.List<Long> bases = listSegmentBases(dir);
        PartitionLog log = new PartitionLog(dir, maxSegmentBytes, flushIntervalBatches);
        if (bases.isEmpty()) {
            log.rollTo(0);
            return log;
        }
        for (int i = 0; i < bases.size(); i++) {
            long base = bases.get(i);
            boolean last = i == bases.size() - 1;
            LogSegment segment = LogSegment.open(dir, base, last, flushIntervalBatches);
            log.segments.put(base, segment);
        }
        log.active = log.segments.lastEntry().getValue();
        return log;
    }

    private static java.util.List<Long> listSegmentBases(Path dir) throws IOException {
        java.util.List<Long> bases = new java.util.ArrayList<>();
        try (Stream<Path> files = Files.list(dir)) {
            for (Path file : files.toList()) {
                Matcher matcher = LOG_FILE.matcher(file.getFileName().toString());
                if (matcher.matches()) {
                    bases.add(Long.parseLong(matcher.group(1)));
                }
            }
        }
        java.util.Collections.sort(bases);
        return bases;
    }

    /**
     * Appends one batch, rolling to a new segment first if the active one has reached
     * its size limit. Returns the baseOffset the batch is assigned.
     */
    public synchronized long append(byte[] batchBytes) throws IOException {
        if (active.sizeInBytes() >= maxSegmentBytes) {
            // A rolled segment is immutable from here on: force it first so the
            // durable prefix carries across the roll and durableOffset stays a
            // partition-wide guarantee, not a per-segment one.
            active.force();
            rollTo(active.nextOffset());
        }
        return active.append(batchBytes);
    }

    private void rollTo(long baseOffset) throws IOException {
        LogSegment segment = LogSegment.create(dir, baseOffset, flushIntervalBatches);
        segments.put(baseOffset, segment);
        active = segment;
    }

    /** The batch containing {@code offset} — header only; records stay opaque here. */
    public synchronized RecordBatch read(long offset) throws IOException {
        Map.Entry<Long, LogSegment> floor = segments.floorEntry(offset);
        if (floor == null || offset >= floor.getValue().nextOffset()) {
            throw new IOException("offset " + offset + " is outside the partition log ["
                    + firstOffset() + ", " + nextOffset() + ")");
        }
        return floor.getValue().read(offset);
    }

    /**
     * The complete batches from {@code offset} up to {@code highWatermark}, capped at
     * {@code maxBytes}, returned as file slices rather than copied bytes — the fetch
     * path's zero-copy source. The batch containing {@code offset} is always included
     * whole (a consumer filters records before its own offset, as Kafka does), and the
     * first batch is included even when it alone exceeds {@code maxBytes} so a
     * consumer can always make progress. Further batches are added while the total
     * stays within the cap. Volatile offset snapshot is taken under the same monitor
     * as appends, so a batch is either fully in or wholly outside the range.
     */
    public synchronized LogRange readRange(long offset, long maxBytes, long highWatermark) throws IOException {
        long first = firstOffset();
        long cap = Math.min(highWatermark, nextOffset());
        if (offset < first || offset > cap) {
            throw new IOException("offset " + offset + " is outside the readable range ["
                    + first + ", " + cap + "]");
        }
        if (offset == cap) {
            return LogRange.empty();
        }
        Map.Entry<Long, LogSegment> floor = segments.floorEntry(offset);
        if (floor == null) {
            throw new IOException("no segment holds offset " + offset);
        }
        List<LogRange.Slice> slices = new ArrayList<>();
        long total = 0;
        boolean firstBatch = true;
        boolean full = false;
        for (Map.Entry<Long, LogSegment> entry : segments.tailMap(floor.getKey(), true).entrySet()) {
            if (full) {
                break;
            }
            LogSegment segment = entry.getValue();
            if (segment.baseOffset() >= cap) {
                break;
            }
            long position = entry.getKey().equals(floor.getKey()) ? segment.positionOf(offset) : 0;
            long segmentEnd = segment.sizeInBytes();
            while (position < segmentEnd) {
                RecordBatch.BatchSummary summary = segment.summaryAt(position);
                if (summary.lastOffset() >= cap) {
                    break; // never expose a batch past the high watermark
                }
                if (!firstBatch && total + summary.size() > maxBytes) {
                    full = true;
                    break;
                }
                addSlice(slices, segment.channel(), position, summary.size());
                total += summary.size();
                firstBatch = false;
                position += summary.size();
            }
        }
        return new LogRange(total, slices);
    }

    /** Coalesces adjacent batches inside one segment into a single slice. */
    private static void addSlice(List<LogRange.Slice> slices, FileChannel channel, long position, long length) {
        if (!slices.isEmpty()) {
            LogRange.Slice last = slices.get(slices.size() - 1);
            if (last.channel() == channel && last.position() + last.length() == position) {
                slices.set(slices.size() - 1, new LogRange.Slice(channel, last.position(), last.length() + length));
                return;
            }
        }
        slices.add(new LogRange.Slice(channel, position, length));
    }

    /** The offset the next append is assigned: lastOffset + 1. */
    public synchronized long nextOffset() {
        return active.nextOffset();
    }

    /**
     * The offset the next append gets once forced: every offset below it is on disk
     * (earlier segments are forced before they roll). Equals {@link #nextOffset} at
     * rest under the default per-batch fsync policy; the produce path's acks=all
     * wait compares this against the batch's last offset + 1.
     */
    public synchronized long durableOffset() {
        return active.durableOffset();
    }

    public synchronized long firstOffset() {
        return segments.firstKey();
    }

    public synchronized int segmentCount() {
        return segments.size();
    }

    public Path dir() {
        return dir;
    }

    /** fsync the active segment — the policy lives in LogSegment.append. */
    public synchronized void force() throws IOException {
        active.force();
    }

    @Override
    public synchronized void close() throws IOException {
        IOException first = null;
        for (LogSegment segment : segments.values()) {
            try {
                segment.close();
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
