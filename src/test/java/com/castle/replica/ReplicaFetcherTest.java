package com.castle.replica;

import com.castle.broker.BrokerState;
import com.castle.broker.ClusterTopology;
import com.castle.broker.TopicCatalog;
import com.castle.harness.InProcessCastle;
import com.castle.record.TestBatches;
import com.castle.storage.PartitionLog;
import com.castle.storage.PartitionLogs;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The follower fetcher: batch splitting into the local log, and one full fetch round
 * against a real in-process leader (the Fetch API over a socket, replica_id set).
 *
 * <p>Run with: {@code mvn -q -Dtest=ReplicaFetcherTest test}
 */
class ReplicaFetcherTest {

    @TempDir
    Path tmp;

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] out = new byte[first.length + second.length];
        System.arraycopy(first, 0, out, 0, first.length);
        System.arraycopy(second, 0, out, first.length, second.length);
        return out;
    }

    @Test
    @DisplayName("appendBatches splits a concatenated records field into batches and appends each verbatim")
    void appendBatchesSplitsAndAppends() throws Exception {
        Path dir = tmp.resolve("demo-0");
        try (PartitionLog log = PartitionLog.create(dir, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 1)) {
            byte[] first = TestBatches.batch(0, 1000L, "a", "b", "c");
            byte[] second = TestBatches.batch(0, 2000L, "d", "e");
            ReplicaFetcher.appendBatches(log, concat(first, second));

            assertEquals(5, log.nextOffset());
            assertEquals(0, log.read(0).baseOffset());
            assertEquals(3, log.read(0).recordCount());
            assertEquals("a", log.read(0).records().get(0).valueAsString());
            assertEquals(3, log.read(3).baseOffset());
            assertEquals(2, log.read(3).recordCount());
            assertEquals(3, log.read(3).records().get(0).offset());
            assertEquals("e", log.read(4).records().get(1).valueAsString(), "read(4) returns the batch holding offset 4");
        }
    }

    @Test
    @DisplayName("fetchOnce: a follower fetches from the leader with its broker id and its log catches up byte for byte")
    void followerCatchesUp() throws Exception {
        try (InProcessCastle leader = InProcessCastle.start()) {
            leader.state().topics().create("repl", 1);
            byte[] first = TestBatches.batch(0, 1000L, "a", "b", "c");
            leader.state().logs().getOrCreate("repl", 0).append(first);

            ClusterTopology topology = new ClusterTopology(
                    List.of(new ClusterTopology.Node(1, "127.0.0.1", leader.port()),
                            new ClusterTopology.Node(2, "127.0.0.1", 0)),
                    1,
                    Map.of(new ClusterTopology.TopicPartition("repl", 0),
                            new ClusterTopology.Assignment(1, List.of(1, 2))),
                    1);
            try (BrokerState follower = new BrokerState(2, "127.0.0.1", 0, "castle-test",
                    new TopicCatalog(1), new PartitionLogs(tmp.resolve("follower")), topology)) {
                follower.topics().create("repl", 1);

                try (ReplicaFetcher fetcher = new ReplicaFetcher(follower, 50, 1024 * 1024, 20)) {
                    fetcher.fetchOnce();

                    PartitionLog followerLog = follower.logs().getOrCreate("repl", 0);
                    assertEquals(3, followerLog.nextOffset(), "the follower appended what the leader had");
                    assertArrayEquals(
                            Files.readAllBytes(leader.state().logs().getOrCreate("repl", 0).dir()
                                    .resolve("00000000000000000000.log")),
                            Files.readAllBytes(followerLog.dir().resolve("00000000000000000000.log")),
                            "the follower's log is byte-for-byte the leader's");

                    // the leader appends more; the next round catches up again
                    leader.state().logs().getOrCreate("repl", 0).append(TestBatches.batch(0, 2000L, "d", "e"));
                    fetcher.fetchOnce();

                    assertEquals(5, followerLog.nextOffset());
                    assertArrayEquals(
                            Files.readAllBytes(leader.state().logs().getOrCreate("repl", 0).dir()
                                    .resolve("00000000000000000000.log")),
                            Files.readAllBytes(followerLog.dir().resolve("00000000000000000000.log")));
                }
            }
        }
    }
}
