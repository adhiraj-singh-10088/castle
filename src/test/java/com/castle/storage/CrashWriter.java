package com.castle.storage;

import java.nio.file.Files;
import java.nio.file.Path;

import com.castle.record.TestBatches;

/**
 * The victim of the kill -9 crash test: a separate JVM appending batches to a partition
 * log until it is SIGKILLed mid-loop. Runs in src/test only; the parent test spawns it
 * with the test classpath, waits for real progress on disk, then kills it without
 * warning — the whole point.
 */
public final class CrashWriter {

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]);
        int flushInterval = args.length > 1 ? Integer.parseInt(args[1]) : 1;
        try (PartitionLog log = PartitionLog.open(dir,
                PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, flushInterval)) {
            long i = 0;
            while (true) {
                log.append(TestBatches.batch(0, 1_798_000_000_000L, "crash-" + i));
                i++;
                if (i % 20 == 0) {
                    log.force();
                    Thread.sleep(2);
                }
            }
        }
    }

    private CrashWriter() {
        throw new IllegalStateException("main() only");
    }
}
