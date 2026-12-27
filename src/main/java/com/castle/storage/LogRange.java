package com.castle.storage;

import java.nio.channels.FileChannel;
import java.util.List;

/**
 * A contiguous range of complete batches from one partition log, laid out for a
 * fetch response: the total byte count plus the file slices that hold those bytes.
 *
 * <p>The slices are regions of the segments' log files, in offset order. The broker
 * hands them to {@link com.castle.protocol.ResponseBody} as file parts, so the fetch
 * path writes records to the socket without copying them into the JVM heap
 * ({@code FileChannel.transferTo} → {@code sendfile(2)} on Linux). One slice covers
 * a run of contiguous batches inside a single segment; a fetch that crosses a
 * segment boundary yields one slice per segment.
 */
public record LogRange(long byteCount, List<Slice> slices) {

    /** One contiguous region of a segment's log file: channel, position, length. */
    public record Slice(FileChannel channel, long position, long length) {
    }

    public LogRange {
        slices = List.copyOf(slices);
    }

    public static LogRange empty() {
        return new LogRange(0, List.of());
    }
}
