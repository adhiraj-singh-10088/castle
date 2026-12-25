package com.castle.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Sparse offset→position index for one log segment, in Kafka's .index format.
 *
 * <p>Each entry is 8 bytes: an int32 offset relative to the segment's base offset and an
 * int32 physical position in the segment's log file. Entries are sparse — roughly one per
 * 4 KB of log — so a fetch for offset N binary-searches to the <i>greatest entry at or
 * before</i> N and scans forward from there. That trade (a short scan instead of an
 * entry per batch) is the whole reason the index stays small enough to keep in memory.
 *
 * <p>The index is derived state: it is written as entries land, and losing it is a
 * rebuild, not a failure — {@link #clear()} plus a log scan by the segment restores it.
 * A torn tail entry (a crash mid-write) is dropped on open for the same reason.
 */
public final class OffsetIndex implements Closeable {

    /** Width of one entry: int32 relative offset + int32 physical position. */
    public static final int ENTRY_BYTES = 8;
    /** One index entry per ~4 KB of log, Kafka's default sparse interval. */
    public static final int SPARSE_INTERVAL_BYTES = 4096;

    private final Path file;
    private final FileChannel channel;
    private final long baseOffset;
    private int[] relativeOffsets = new int[16];
    private int[] positions = new int[16];
    private int size;

    /**
     * Opens the index file, loading any complete entries it holds. A missing file means
     * an empty index; a torn trailing entry is dropped. Monotonicity is enforced on
     * load — a file that fails it must be rebuilt by the caller, so that failure is
     * thrown, not swallowed.
     */
    public OffsetIndex(Path file, long baseOffset) throws IOException {
        this.file = file;
        this.baseOffset = baseOffset;
        this.channel = FileChannel.open(file,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        if (channel.size() > 0) {
            try {
                load(channel.size());
            } catch (IOException corrupt) {
                // A file that fails to load is the caller's signal to delete and
                // rebuild — but this instance is dead either way, so its channel
                // must not leak behind the thrown exception.
                channel.close();
                throw corrupt;
            }
        }
    }

    private void load(long fileSize) throws IOException {
        long completeEntries = fileSize / ENTRY_BYTES;
        ByteBuffer entries = ByteBuffer.allocate((int) (completeEntries * ENTRY_BYTES));
        long read = 0;
        while (entries.hasRemaining()) {
            int n = channel.read(entries, read);
            if (n < 0) {
                throw new IOException("index shrank while reading: " + file);
            }
            read += n;
        }
        entries.flip();
        int previousRelative = -1;
        while (entries.remaining() >= ENTRY_BYTES) {
            int relative = entries.getInt();
            int position = entries.getInt();
            if (relative <= previousRelative) {
                throw new IOException("index " + file + " is not monotonic at relative offset "
                        + relative + " — delete it and rebuild from the log");
            }
            store(relative, position);
            previousRelative = relative;
        }
        if (fileSize % ENTRY_BYTES != 0) {
            // A crash between entry writes leaves a partial 8-byte record; the entry
            // never existed, so the file is truncated back to whole entries.
            channel.truncate(completeEntries * ENTRY_BYTES);
        }
    }

    /**
     * Appends an entry when the sparse interval allows it — always for the first batch
     * of the segment, then whenever {@code physicalPosition} has moved ~4 KB past the
     * last indexed position. Returns whether an entry was written.
     */
    public boolean maybeAppend(long absoluteOffset, int physicalPosition) throws IOException {
        if (size > 0 && physicalPosition - positions[size - 1] < SPARSE_INTERVAL_BYTES) {
            return false;
        }
        append(absoluteOffset, physicalPosition);
        return true;
    }

    /** Forces an entry into the index regardless of the sparse interval. */
    public void append(long absoluteOffset, int physicalPosition) throws IOException {
        int relative = Math.toIntExact(absoluteOffset - baseOffset);
        if (relative < 0) {
            throw new IOException("offset " + absoluteOffset + " is below the segment base " + baseOffset);
        }
        if (physicalPosition < 0) {
            throw new IOException("negative physical position " + physicalPosition);
        }
        if (size > 0 && relative <= relativeOffsets[size - 1]) {
            throw new IOException("index offsets must increase: " + relative
                    + " after " + relativeOffsets[size - 1]);
        }
        store(relative, physicalPosition);
        ByteBuffer entry = ByteBuffer.allocate(ENTRY_BYTES);
        entry.putInt(relative).putInt(physicalPosition).flip();
        long writeAt = (long) (size - 1) * ENTRY_BYTES;
        while (entry.hasRemaining()) {
            channel.write(entry, writeAt);
        }
    }

    private void store(int relative, int position) {
        if (size == relativeOffsets.length) {
            int[] offsets = new int[size * 2];
            int[] newPositions = new int[size * 2];
            System.arraycopy(relativeOffsets, 0, offsets, 0, size);
            System.arraycopy(positions, 0, newPositions, 0, size);
            this.relativeOffsets = offsets;
            this.positions = newPositions;
        }
        relativeOffsets[size] = relative;
        positions[size] = position;
        size++;
    }

    /**
     * Binary search for the greatest indexed entry at or before {@code absoluteOffset},
     * returning its physical position. Returns -1 when the offset lies before the first
     * entry (or the index is empty) — the caller decides what that means.
     */
    public long lookup(long absoluteOffset) {
        int target = (int) (absoluteOffset - baseOffset);
        if (size == 0 || target < relativeOffsets[0]) {
            return -1;
        }
        int low = 0;
        int high = size - 1;
        while (low < high) {
            int middle = (low + high + 1) >>> 1;
            if (relativeOffsets[middle] <= target) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        return positions[low];
    }

    /** Drops every entry and empties the file — the first half of a rebuild. */
    public void clear() throws IOException {
        channel.truncate(0);
        size = 0;
    }

    /** Flushes index bytes to disk; cheap because the file is sparse. */
    public void force() throws IOException {
        channel.force(true);
    }

    public int entries() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /** Physical position of the most recent entry, or 0 for an empty index. */
    public long lastPosition() {
        return size == 0 ? 0 : positions[size - 1];
    }

    /** Relative offset of entry {@code i} — open-time validation reads these. */
    public int relativeOffsetAt(int i) {
        return relativeOffsets[i];
    }

    /** Physical position of entry {@code i}. */
    public int positionAt(int i) {
        return positions[i];
    }

    public Path file() {
        return file;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    static void delete(Path file) throws IOException {
        Files.deleteIfExists(file);
    }
}
