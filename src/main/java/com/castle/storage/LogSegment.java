package com.castle.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import com.castle.record.RecordBatch;

/**
 * One log segment: a {@code <baseOffset>.log} file holding raw record batches verbatim,
 * plus its derived {@code <baseOffset>.index}.
 *
 * <p>The write path here is deliberately thin. {@link #append(byte[])} validates the
 * batch header and its CRC, rewrites the 8 baseOffset bytes to the offset this append is
 * assigned (exactly what Kafka does — the CRC excludes baseOffset, so the batch stays
 * valid), then writes the bytes untouched. No record is ever decoded: the offset span
 * comes from the header's lastOffsetDelta, and no record body is read.
 *
 * <p>Physical positions are ints because Kafka's index format uses int32 positions —
 * segments roll long before 2 GB in practice.
 */
public final class LogSegment implements Closeable {

    private static final String LOG_SUFFIX = ".log";
    private static final String INDEX_SUFFIX = ".index";

    private final Path dir;
    private final long baseOffset;
    private final Path logFile;
    private final FileChannel channel;
    private final OffsetIndex index;
    private final int flushIntervalBatches;
    private int batchesSinceFlush;
    /** Log end offset inside this segment: the offset the next append is assigned. */
    private long nextOffset;
    /** Append position in the log file — bytes of complete batches so far. */
    private long writePosition;
    /**
     * The offset the next append will get once the latest forced bytes are counted:
     * everything below it has been through {@link FileChannel#force}. Under the default
     * per-batch policy it equals {@link #nextOffset} after every append; with a larger
     * flush interval it trails until the next force — the number the produce path's
     * acks=all wait reads. Volatile because the waiting thread is not the appending one.
     */
    private volatile long durableOffset;

    private LogSegment(Path dir, long baseOffset, Path logFile, FileChannel channel, OffsetIndex index,
            int flushIntervalBatches) {
        this.dir = dir;
        this.baseOffset = baseOffset;
        this.logFile = logFile;
        this.channel = channel;
        this.index = index;
        this.flushIntervalBatches = Math.max(1, flushIntervalBatches);
    }

    /** The fsync policy castle ships with: one fsync per appended batch. */
    public static final int FLUSH_EVERY_BATCH = 1;

    /** Creates fresh, empty log and index files, truncating whatever was there. */
    public static LogSegment create(Path dir, long baseOffset) throws IOException {
        return create(dir, baseOffset, FLUSH_EVERY_BATCH);
    }

    /** Creates fresh, empty log and index files, truncating whatever was there. */
    public static LogSegment create(Path dir, long baseOffset, int flushIntervalBatches) throws IOException {
        Files.createDirectories(dir);
        Path logFile = dir.resolve(fileName(baseOffset, LOG_SUFFIX));
        OffsetIndex.delete(dir.resolve(fileName(baseOffset, INDEX_SUFFIX)));
        FileChannel channel = FileChannel.open(logFile,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
        OffsetIndex index = new OffsetIndex(dir.resolve(fileName(baseOffset, INDEX_SUFFIX)), baseOffset);
        LogSegment segment = new LogSegment(dir, baseOffset, logFile, channel, index, flushIntervalBatches);
        segment.nextOffset = baseOffset;
        segment.writePosition = 0;
        segment.durableOffset = baseOffset;
        return segment;
    }

    /**
     * Opens an existing segment as startup recovery: restores append position and log
     * end offset from the files, truncates a torn trailing batch (a crash mid-write)
     * so the segment ends at its last complete batch, and rebuilds the index from the
     * log when it is missing or stale — every index entry is validated against the
     * log before the walk trusts it, because the index is derived state.
     */
    public static LogSegment open(Path dir, long baseOffset) throws IOException {
        return open(dir, baseOffset, true, FLUSH_EVERY_BATCH);
    }

    /**
     * Opens an existing segment. {@code tolerateCorruption} is the startup-recovery
     * switch: when set, a batch that is truncated, fails to parse, fails CRC-32C, or
     * breaks the offset sequence ends the walk and the file is truncated back to the
     * last complete batch; when unset (segments that were rolled while complete), any
     * such damage fails the open loudly.
     */
    public static LogSegment open(Path dir, long baseOffset, boolean tolerateCorruption,
            int flushIntervalBatches) throws IOException {
        Path logFile = dir.resolve(fileName(baseOffset, LOG_SUFFIX));
        if (!Files.exists(logFile)) {
            throw new IOException("no log file for segment " + logFile);
        }
        FileChannel channel = FileChannel.open(logFile, StandardOpenOption.READ, StandardOpenOption.WRITE);
        Path indexFile = dir.resolve(fileName(baseOffset, INDEX_SUFFIX));
        OffsetIndex index;
        try {
            index = new OffsetIndex(indexFile, baseOffset);
        } catch (IOException corrupt) {
            // The index is derived state — a file that fails to load is deleted and
            // rebuilt from the log below, never a failed open. The failed instance's
            // channel is closed by the OffsetIndex constructor before it rethrows.
            OffsetIndex.delete(indexFile);
            index = new OffsetIndex(indexFile, baseOffset);
        }
        LogSegment segment = new LogSegment(dir, baseOffset, logFile, channel, index, flushIntervalBatches);
        try {
            segment.restoreFromLog(tolerateCorruption);
        } catch (IOException e) {
            // A failed open must not leak the channels it opened on the way to failing.
            segment.close();
            throw e;
        }
        if (tolerateCorruption && segment.writePosition < channel.size()) {
            // The walk stopped short: torn or unparseable trailing bytes. Recovery
            // truncates at the last complete batch — never a silent phantom append.
            channel.truncate(segment.writePosition);
            channel.force(true);
        }
        if (segment.index.isEmpty() && segment.writePosition > 0) {
            // A missing, deleted, or discarded index is rebuilt as part of the open —
            // derived state, never a failure (docs/03-write-path.md).
            segment.rebuildIndex();
        }
        // Whatever complete batches the file holds are the log this process adopts;
        // recovery has just walked and (if needed) forced them.
        segment.durableOffset = segment.nextOffset;
        return segment;
    }

    /**
     * Walks the log from the last index-validated position (or the start) to the end,
     * setting {@code nextOffset} from the last complete batch and {@code writePosition}
     * to the end of that batch. A trailing batch that is truncated, complete in length
     * but unparseable (garbage from a torn write), CRC-invalid, or discontinuous with
     * the offset sequence stops the walk — the two extra shapes a kill -9 leaves when
     * the header reached the disk but the body did not flush. A segment opened with
     * {@code tolerateCorruption = false} must replay to its very last byte — any such
     * damage there is not a torn tail and fails the open.
     */
    private void restoreFromLog(boolean tolerateCorruption) throws IOException {
        WalkStart start = validatedWalkStart();
        long position = start.position();
        long lastOffset = start.gateOffset();
        while (position + RecordBatch.PREFIX_SIZE <= channel.size()) {
            int totalSize = RecordBatch.PREFIX_SIZE + batchLengthAt(position);
            if (totalSize < 0 || position + totalSize > channel.size()) {
                break; // truncated tail — the open decides: truncate or fail loudly
            }
            RecordBatch batch;
            try {
                batch = readBatch(position);
            } catch (IOException corrupt) {
                if (!tolerateCorruption) {
                    throw corrupt;
                }
                break; // complete length, broken content — a torn write's tail
            }
            if (!batch.verifyCrc() || batch.baseOffset() != lastOffset + 1) {
                if (!tolerateCorruption) {
                    throw new IOException("segment " + logFile + " has a batch at position "
                            + position + (batch.verifyCrc()
                                    ? " whose baseOffset " + batch.baseOffset()
                                            + " does not continue offset " + lastOffset
                                    : " that fails CRC-32C")
                            + " — it was rolled complete, so this is damage, not a torn tail");
                }
                break; // header-shaped garbage or an offset rewind — truncate it on open
            }
            lastOffset = batch.lastOffset();
            position += totalSize;
        }
        if (!tolerateCorruption && position != channel.size()) {
            throw new IOException("segment " + logFile + " ends with a truncated batch at position "
                    + position + " of " + channel.size()
                    + " — it was rolled complete, so this is damage, not a torn tail");
        }
        this.nextOffset = lastOffset + 1;
        this.writePosition = Math.min(position, channel.size());
    }

    /**
     * Where the recovery walk starts and the offset the first walked batch must
     * continue: the last index entry's position when <em>every</em> entry still matches
     * the log, or the file start with the index cleared when any entry is stale — a
     * position past the file, garbage bytes, a batch whose base offset is not the
     * entry's, or a batch that fails CRC. The index is derived state; it must never
     * rewind the log end offset or lie about where a batch lives.
     */
    private record WalkStart(long position, long gateOffset) {
    }

    private WalkStart validatedWalkStart() throws IOException {
        for (int i = 0; i < index.entries(); i++) {
            long position = index.positionAt(i);
            long entryOffset = baseOffset + index.relativeOffsetAt(i);
            boolean valid = position >= 0 && position + RecordBatch.PREFIX_SIZE <= channel.size();
            if (valid) {
                try {
                    RecordBatch batch = readBatch(position);
                    valid = batch.verifyCrc() && batch.baseOffset() == entryOffset;
                } catch (IOException corrupt) {
                    valid = false;
                }
            }
            if (!valid) {
                index.clear();
                return new WalkStart(0, baseOffset - 1);
            }
        }
        if (index.isEmpty()) {
            return new WalkStart(0, baseOffset - 1);
        }
        // The walk re-reads the batch under the last entry, so the gate seed is one
        // behind that batch's own base offset — a healthy entry then passes as-is.
        return new WalkStart(index.lastPosition(),
                baseOffset + index.relativeOffsetAt(index.entries() - 1) - 1);
    }

    /** The baseOffset→position the fetch path binary-searches for, from the sparse index. */
    public RecordBatch read(long offset) throws IOException {
        return readBatch(positionOf(offset));
    }

    /**
     * File position of the batch that contains {@code offset}: the sparse index
     * lookup plus a forward walk of the batch headers (no record bytes read). The
     * fetch path uses it to start a zero-copy read at the right file position.
     */
    public long positionOf(long offset) throws IOException {
        if (offset < baseOffset || offset >= nextOffset) {
            throw new IOException("offset " + offset + " is outside segment ["
                    + baseOffset + ", " + nextOffset + ")");
        }
        long position = index.lookup(offset);
        if (position < 0) {
            position = 0; // before the first entry — only possible for a rebuilt-empty index
        }
        while (true) {
            if (position + RecordBatch.HEADER_SIZE > channel.size()) {
                throw new IOException("offset " + offset + " runs past the log end at position " + position);
            }
            RecordBatch.BatchSummary summary = summaryAt(position);
            if (summary.lastOffset() >= offset) {
                return position;
            }
            position += summary.size();
        }
    }

    /** Header-only summary of the batch at {@code position}: 61 bytes read, nothing decoded. */
    RecordBatch.BatchSummary summaryAt(long position) throws IOException {
        if (position + RecordBatch.HEADER_SIZE > channel.size()) {
            throw new IOException("truncated batch header at position " + position
                    + " of " + channel.size());
        }
        return RecordBatch.readSummary(readInto(position, RecordBatch.HEADER_SIZE));
    }

    /**
     * Appends one batch and returns the baseOffset assigned to it. The caller supplies
     * the raw batch bytes exactly as received — the array must hold exactly one
     * complete batch and nothing else; a produce request carrying several batches is
     * appended one {@code append} call per batch (Week 4 wires that loop). The CRC is
     * verified first — an invalid batch never touches the disk (the produce handler
     * maps this to CORRUPT_MESSAGE).
     */
    public long append(byte[] batchBytes) throws IOException {
        RecordBatch batch = RecordBatch.parse(batchBytes);
        if (batch.size() != batchBytes.length) {
            throw new IOException("append takes exactly one batch — header says " + batch.size()
                    + " bytes, the array holds " + batchBytes.length
                    + "; write multi-batch requests one append call per batch");
        }
        if (batch.recordCount() < 1) {
            throw new IOException("refusing to append a batch with " + batch.recordCount() + " records");
        }
        if (!batch.verifyCrc()) {
            throw new IOException("batch failed CRC-32C — rejecting with CORRUPT_MESSAGE");
        }
        long assigned = nextOffset;
        patchBaseOffset(batchBytes, assigned);
        int entryPosition = (int) writePosition;
        ByteBuffer buffer = ByteBuffer.wrap(batchBytes);
        while (buffer.hasRemaining()) {
            channel.write(buffer, writePosition + buffer.position());
        }
        writePosition += batchBytes.length;
        // The offset span is what the header claims for its records: baseOffset ..
        // baseOffset + lastOffsetDelta. Advancing by recordCount instead would assign
        // offsets this batch never holds (a CRC-valid header can disagree with its
        // body — Kafka computes log-end-offset from the batch's lastOffset too).
        nextOffset = assigned + batch.lastOffsetDelta() + 1;
        index.maybeAppend(assigned, entryPosition);
        if (++batchesSinceFlush >= flushIntervalBatches) {
            // fsync policy: FLUSH_EVERY_BATCH (1) is the castle default — every append
            // is on disk before append() returns. Larger intervals trade durability
            // for throughput; see docs/03-write-path.md.
            force();
            batchesSinceFlush = 0;
        }
        return assigned;
    }

    /** Rewrites the 8 baseOffset bytes, the one field the broker owns on append. */
    private static void patchBaseOffset(byte[] batchBytes, long assigned) {
        batchBytes[0] = (byte) (assigned >>> 56);
        batchBytes[1] = (byte) (assigned >>> 48);
        batchBytes[2] = (byte) (assigned >>> 40);
        batchBytes[3] = (byte) (assigned >>> 32);
        batchBytes[4] = (byte) (assigned >>> 24);
        batchBytes[5] = (byte) (assigned >>> 16);
        batchBytes[6] = (byte) (assigned >>> 8);
        batchBytes[7] = (byte) assigned;
    }

    /**
     * Deletes every index entry and rebuilds them by scanning the log: one entry per
     * complete batch found (the rebuild is not sparse — it indexes everything — which
     * is legal and simpler; the sparse interval only governs appends). The scan trusts
     * only what the recovery walk trusts — a batch must parse, verify CRC-32C and
     * continue the offset sequence — so the rebuilt index never covers a damaged
     * tail. Restores {@code nextOffset} and {@code writePosition} from the scan.
     * Returns the entry count.
     */
    public long rebuildIndex() throws IOException {
        index.clear();
        long position = 0;
        long lastOffset = baseOffset - 1;
        while (position + RecordBatch.PREFIX_SIZE <= channel.size()) {
            int totalSize = RecordBatch.PREFIX_SIZE + batchLengthAt(position);
            if (totalSize < 0 || position + totalSize > channel.size()) {
                break;
            }
            RecordBatch batch;
            try {
                batch = readBatch(position);
            } catch (IOException corrupt) {
                break; // unparseable bytes end the trusted prefix
            }
            if (!batch.verifyCrc() || batch.baseOffset() != lastOffset + 1) {
                break; // same gate as the recovery walk — no damaged batch is indexed
            }
            index.append(batch.baseOffset(), (int) position);
            lastOffset = batch.lastOffset();
            position += totalSize;
        }
        this.nextOffset = lastOffset + 1;
        this.writePosition = Math.min(position, channel.size());
        this.durableOffset = this.nextOffset;
        return index.entries();
    }

    /** Forces log and index to disk — the fsync the configured policy decides on. */
    public void force() throws IOException {
        channel.force(true);
        index.force();
        durableOffset = nextOffset;
    }

    private int batchLengthAt(long position) throws IOException {
        ByteBuffer prefix = readInto(position, RecordBatch.PREFIX_SIZE);
        if (prefix.remaining() < RecordBatch.PREFIX_SIZE) {
            return -1;
        }
        return prefix.getInt(Long.BYTES);
    }

    private RecordBatch readBatch(long position) throws IOException {
        int totalSize = RecordBatch.PREFIX_SIZE + batchLengthAt(position);
        if (totalSize < RecordBatch.HEADER_SIZE || position + totalSize > channel.size()) {
            throw new IOException("corrupt batch at position " + position);
        }
        ByteBuffer bytes = readInto(position, totalSize);
        return RecordBatch.parse(bytes);
    }

    /** Positional read — never disturbs the channel's append state. */
    private ByteBuffer readInto(long position, int length) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        long at = position;
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer, at);
            if (n < 0) {
                break; // short file — caller judges completeness
            }
            at += n;
        }
        buffer.flip();
        return buffer;
    }

    static String fileName(long baseOffset, String suffix) {
        return String.format("%020d", baseOffset) + suffix;
    }

    public Path dir() {
        return dir;
    }

    public Path logFile() {
        return logFile;
    }

    public long baseOffset() {
        return baseOffset;
    }

    /** Offset the next append gets: lastOffset + 1, or the segment base when empty. */
    public long nextOffset() {
        return nextOffset;
    }

    /**
     * The offset the next append gets once the forced prefix is counted: every offset
     * below this one has been fsynced. Equals {@link #nextOffset} at rest under the
     * default per-batch policy.
     */
    public long durableOffset() {
        return durableOffset;
    }

    /** Offset of the last record in the segment, or baseOffset - 1 when empty. */
    public long lastOffset() {
        return nextOffset - 1;
    }

    /** Bytes of complete batches on disk. */
    public long sizeInBytes() {
        return writePosition;
    }

    public int indexEntries() {
        return index.entries();
    }

    OffsetIndex index() {
        return index;
    }

    /**
     * The segment's open log file channel — handed to the fetch path's zero-copy
     * slices. Package-private: only the owning partition log builds slices; the
     * network layer receives them already wrapped as response parts.
     */
    FileChannel channel() {
        return channel;
    }

    @Override
    public void close() throws IOException {
        channel.close();
        index.close();
    }
}
