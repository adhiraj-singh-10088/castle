package com.castle.broker;

import com.castle.record.TestBatches;
import com.castle.storage.PartitionLog;
import com.castle.storage.PartitionLogs;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * BrokerState startup cleanup: the constructor owns the partition logs once they are
 * handed in, so a failed eager open of the offsets log must close them before throwing —
 * a failed start may not leak their file channels.
 *
 * <p>Run with: {@code mvn -q -Dtest=BrokerStateTest test}
 */
class BrokerStateTest {

    @TempDir
    Path tmp;

    @Test
    @DisplayName("an offsets-log open failure closes the partition logs before the constructor throws")
    void failedStartupClosesPartitionLogs() throws IOException {
        PartitionLogs logs = new PartitionLogs(tmp);
        PartitionLog demo = logs.getOrCreate("demo", 0);
        long first = demo.append(TestBatches.batch(0, 1000L, "before"));
        assertEquals(0, first);

        // Make the offsets log unopenable: its .log path is a directory, so FileChannel.open fails.
        Path brokenLog = tmp.resolve("__consumer_offsets-0").resolve("00000000000000000000.log");
        Files.createDirectories(brokenLog);

        assertThrows(IOException.class, () -> new BrokerState(1, "127.0.0.1", 9092,
                "castle-test", new TopicCatalog(1), logs));

        // The partition log's channel was closed on the constructor's failure path.
        assertThrows(IOException.class, () -> demo.append(TestBatches.batch(0, 1000L, "after")));
        assertTrue(Files.exists(brokenLog), "the failure leaves the filesystem as it found it");
    }
}
