package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ResponseBody;
import com.castle.record.TestBatches;
import com.castle.storage.PartitionLog;
import com.castle.storage.PartitionLogs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Fetch v4–11 against the handler directly: field order and version guards, the
 * sessionless header (session_id 0), high watermark = LEO, the error shapes pinned
 * against reference Kafka 3.9 on 9093, zero-copy record slices, and the bounded
 * min_bytes/max_wait_ms wait on the shared delayed-response watch list.
 *
 * <p>Run with: {@code mvn -q -Dtest=FetchHandlerTest test}
 */
class FetchHandlerTest {

    private static final long TS = 1_780_000_000_000L;
    private static final int MB = 1024 * 1024;

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws Exception {
        state = BrokerState.singleBroker("127.0.0.1", 0, tmp);
        state.topics().create("demo", 1);
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    // ---- request/response helpers ----------------------------------------------------

    private record PartReq(int index, long fetchOffset, int maxBytes) {
    }

    private record TopicReq(String name, List<PartReq> partitions) {
    }

    private record PartResp(int index, int error, long highWatermark, long lastStableOffset,
            long logStartOffset, int abortedTransactions, int preferredReadReplica, byte[] records) {
    }

    private record TopicResp(String name, List<PartResp> partitions) {
    }

    private record FetchResp(int throttle, int error, int sessionId, List<TopicResp> topics) {
    }

    private static ByteBuffer request(short version, int maxWaitMs, int minBytes, int maxBytes,
            int sessionId, List<TopicReq> topics) {
        return request(version, -1, maxWaitMs, minBytes, maxBytes, sessionId, topics);
    }

    private static ByteBuffer request(short version, int replicaId, int maxWaitMs, int minBytes, int maxBytes,
            int sessionId, List<TopicReq> topics) {
        ByteWriter w = new ByteWriter();
        w.int32(replicaId);                             // -1 consumer, >= 0 follower broker id
        w.int32(maxWaitMs);
        w.int32(minBytes);
        w.int32(maxBytes);                              // v3+
        w.int8(0);                                      // isolation_level (v4+)
        if (version >= 7) {
            w.int32(sessionId);
            w.int32(0);                                 // session_epoch
        }
        w.int32(topics.size());
        for (TopicReq topic : topics) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartReq part : topic.partitions()) {
                w.int32(part.index());
                if (version >= 9) {
                    w.int32(-1);                        // current_leader_epoch
                }
                w.int64(part.fetchOffset());
                if (version >= 5) {
                    w.int64(-1);                        // log_start_offset
                }
                w.int32(part.maxBytes());
            }
        }
        if (version >= 7) {
            w.int32(0);                                 // forgotten_topics_data: none
        }
        if (version >= 11) {
            w.string("");                               // rack_id
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private static ByteBuffer simpleRequest(short version, int maxWaitMs, int minBytes, int maxBytes,
            String topic, int partition, long fetchOffset, int partitionMaxBytes) {
        return request(version, maxWaitMs, minBytes, maxBytes, 0,
                List.of(new TopicReq(topic, List.of(new PartReq(partition, fetchOffset, partitionMaxBytes)))));
    }

    private static FetchResp parse(short version, byte[] bytes) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(bytes));
        int throttle = r.int32();                       // v1+
        int error = version >= 7 ? r.int16() : 0;
        int sessionId = version >= 7 ? r.int32() : 0;
        int topicCount = r.arrayCount();
        List<TopicResp> topics = new ArrayList<>(Math.max(topicCount, 0));
        for (int t = 0; t < topicCount; t++) {
            String name = r.string();
            int partitionCount = r.arrayCount();
            List<PartResp> partitions = new ArrayList<>(Math.max(partitionCount, 0));
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                int partError = r.int16();
                long hw = r.int64();
                long lso = r.int64();                   // v4+
                long logStart = version >= 5 ? r.int64() : -1;
                int aborted = r.int32();                // v4+
                int preferred = version >= 11 ? r.int32() : -1;
                int recordsLength = r.int32();
                byte[] records = recordsLength >= 0 ? r.bytes(recordsLength) : null;
                partitions.add(new PartResp(index, partError, hw, lso, logStart, aborted, preferred, records));
            }
            topics.add(new TopicResp(name, partitions));
        }
        assertEquals(0, r.remaining(), "response body has unread bytes");
        return new FetchResp(throttle, error, sessionId, topics);
    }

    private static byte[] bytes(FetchReply reply) throws IOException {
        return await(reply).toByteArray();
    }

    private static byte[] bytes(ResponseBody body) throws IOException {
        return body.toByteArray();
    }

    private static ResponseBody await(FetchReply reply) {
        return switch (reply) {
            case FetchReply.Answer answer -> answer.body();
            case FetchReply.Delayed delayed -> delayed.response().await();
        };
    }

    private static byte[] concat(byte[]... parts) {
        int total = Arrays.stream(parts).mapToInt(p -> p.length).sum();
        byte[] out = new byte[total];
        int at = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, out, at, part.length);
            at += part.length;
        }
        return out;
    }

    private PartitionLog log() throws IOException {
        return state.logs().getOrCreate("demo", 0);
    }

    // ---- success path and version shapes ---------------------------------------------

    @Test
    @DisplayName("v4: fetch from offset 0 returns the stored batch verbatim, HW = LSO = LEO = 3")
    void v4FetchReturnsTheStoredBatch() throws IOException {
        byte[] batch = TestBatches.batch(0, TS, "a", "b", "c");
        log().append(batch);

        FetchResp resp = parse((short) 4, bytes(await(FetchHandler.handle((short) 4,
                simpleRequest((short) 4, 0, 0, MB, "demo", 0, 0, MB), state))));

        assertEquals(0, resp.throttle());
        assertEquals(1, resp.topics().size());
        assertEquals("demo", resp.topics().get(0).name());
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(0, part.index());
        assertEquals(0, part.error());
        assertEquals(3L, part.highWatermark());
        assertEquals(3L, part.lastStableOffset());
        assertEquals(-1L, part.logStartOffset(), "v4 has no log_start_offset field");
        assertEquals(-1, part.abortedTransactions());
        assertEquals(-1, part.preferredReadReplica(), "v4 has no preferred_read_replica field");
        assertArrayEquals(batch, part.records());
    }

    @Test
    @DisplayName("v4–v11: every version parses to the byte with its own field window")
    void allVersionsMatchTheSchema() throws IOException {
        byte[] batch = TestBatches.batch(0, TS, "a", "b", "c");
        log().append(batch);

        for (short version = 4; version <= 11; version++) {
            FetchResp resp = parse(version, bytes(await(FetchHandler.handle(version,
                    simpleRequest(version, 0, 0, MB, "demo", 0, 0, MB), state))));
            assertEquals(0, resp.throttle(), "v" + version);
            if (version >= 7) {
                assertEquals(0, resp.error(), "v" + version + " top-level error");
                assertEquals(0, resp.sessionId(), "v" + version + " session_id is always 0");
            }
            PartResp part = resp.topics().get(0).partitions().get(0);
            assertEquals(0, part.error(), "v" + version);
            assertEquals(3L, part.highWatermark(), "v" + version);
            assertEquals(3L, part.lastStableOffset(), "v" + version);
            assertEquals(version >= 5 ? 0L : -1L, part.logStartOffset(), "v" + version);
            assertEquals(-1, part.preferredReadReplica(), "v" + version + " preferred_read_replica is -1 for consumers");
            assertArrayEquals(batch, part.records(), "v" + version);
        }
    }

    @Test
    @DisplayName("a v7 request carrying a nonzero session id is answered sessionless (0)")
    void sessionIdIsIgnoredAndAnsweredAsZero() throws IOException {
        log().append(TestBatches.batch(0, TS, "a"));
        ByteBuffer body = request((short) 11, 0, 0, MB, 123456,
                List.of(new TopicReq("demo", List.of(new PartReq(0, 0, MB)))));
        FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11, body, state))));
        assertEquals(0, resp.sessionId());
        assertEquals(0, resp.topics().get(0).partitions().get(0).error());
    }

    @Test
    @DisplayName("v11: forgotten topics and rack_id are consumed; two partitions keep request order")
    void twoPartitionsAndTrailingFields() throws IOException {
        state.topics().create("multi", 2);
        byte[] b1 = TestBatches.batch(0, TS, "a1", "a2");
        byte[] b2 = TestBatches.batch(0, TS, "b1");
        state.logs().getOrCreate("multi", 1).append(b2);
        state.logs().getOrCreate("multi", 0).append(b1);

        ByteWriter w = new ByteWriter();
        w.int32(-1).int32(0).int32(0).int32(MB).int8(0).int32(0).int32(0);
        w.int32(1).string("multi").int32(2);
        w.int32(1);                                       // partition 1 first
        w.int32(-1).int64(0).int64(-1).int32(MB);
        w.int32(0);
        w.int32(-1).int64(0).int64(-1).int32(MB);
        w.int32(1).string("forgotten").int32(1).int32(0); // forgotten_topics_data
        w.string("rack-1");                               // rack_id
        FetchResp resp = parse((short) 11,
                bytes(await(FetchHandler.handle((short) 11, ByteBuffer.wrap(w.toByteArray()), state))));

        List<PartResp> parts = resp.topics().get(0).partitions();
        assertEquals(1, parts.get(0).index());
        assertEquals(1L, parts.get(0).highWatermark());
        assertArrayEquals(b2, parts.get(0).records());
        assertEquals(0, parts.get(1).index());
        assertEquals(2L, parts.get(1).highWatermark());
        assertArrayEquals(b1, parts.get(1).records());
    }

    @Test
    @DisplayName("a fetch inside a batch returns the whole batch — the consumer filters records before its offset")
    void fetchInsideBatchReturnsWholeBatch() throws IOException {
        byte[] batch = TestBatches.batch(0, TS, "a", "b", "c", "d", "e");
        log().append(batch);
        FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, MB, "demo", 0, 2, MB), state))));
        assertArrayEquals(batch, resp.topics().get(0).partitions().get(0).records());
    }

    @Test
    @DisplayName("max_bytes caps the batches returned, but the first batch is always included for progress")
    void maxBytesCapsAfterTheFirstBatch() throws IOException {
        byte[] first = TestBatches.batch(0, TS, "a", "b", "c");
        byte[] second = TestBatches.batch(0, TS, "d", "e", "f");
        log().append(first);
        log().append(second);

        // Limit 1 byte: only the first batch fits the "first batch always included" rule.
        FetchResp small = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, 1, "demo", 0, 0, 1), state))));
        assertArrayEquals(first, small.topics().get(0).partitions().get(0).records());

        // Enough room: both batches come back as one contiguous records field.
        FetchResp full = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, MB, "demo", 0, 0, MB), state))));
        assertArrayEquals(concat(first, second), full.topics().get(0).partitions().get(0).records());
    }

    @Test
    @DisplayName("a fetch at the LEO is a normal response with an empty records field (length 0)")
    void fetchAtLeoReturnsEmptyRecords() throws IOException {
        log().append(TestBatches.batch(0, TS, "a", "b", "c"));
        FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, MB, "demo", 0, 3, MB), state))));
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(0, part.error());
        assertEquals(3L, part.highWatermark());
        assertEquals(3L, part.lastStableOffset());
        assertNotNull(part.records());
        assertEquals(0, part.records().length);
    }

    // ---- error shapes -----------------------------------------------------------------

    @Test
    @DisplayName("fetch offset beyond the LEO is OFFSET_OUT_OF_RANGE (1) with the reference's -1 / null shape")
    void fetchOffsetOutOfRange() throws IOException {
        log().append(TestBatches.batch(0, TS, "a", "b", "c"));
        FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, MB, "demo", 0, 4, MB), state))));
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(1, part.error());
        assertEquals(-1L, part.highWatermark());
        assertEquals(-1L, part.lastStableOffset());
        assertEquals(-1L, part.logStartOffset());
        assertEquals(-1, part.abortedTransactions());
        assertEquals(-1, part.preferredReadReplica());
        assertEquals(0, part.records().length);
    }

    @Test
    @DisplayName("unknown topic is error 3 with HW/LSO/log-start -1 and an empty aborted-transactions list")
    void unknownTopicIsError3() throws IOException {
        FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, MB, "ghost", 0, 0, MB), state))));
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(0, resp.error(), "top-level error stays 0 — the partition carries the error");
        assertEquals(3, part.error());
        assertEquals(-1L, part.highWatermark());
        assertEquals(-1L, part.lastStableOffset());
        assertEquals(-1L, part.logStartOffset());
        assertEquals(0, part.abortedTransactions(), "reference Kafka 3.9 on 9093 sends count 0 here");
        assertEquals(-1, part.preferredReadReplica());
        assertEquals(0, part.records().length);
    }

    @Test
    @DisplayName("unknown partition index is error 3 with the same shape")
    void unknownPartitionIsError3() throws IOException {
        FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 0, 0, MB, "demo", 5, 0, MB), state))));
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(5, part.index());
        assertEquals(3, part.error());
        assertEquals(-1L, part.highWatermark());
    }

    // ---- delayed fetch (min_bytes / max_wait_ms) --------------------------------------

    @Test
    @DisplayName("delayed fetch: no data yet → waits, an append wakes it, the answer carries the new batch")
    void delayedFetchWakesOnAppend() throws Exception {
        log().append(TestBatches.batch(0, TS, "old1", "old2", "old3"));

        FetchReply reply = FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 3000, 1, MB, "demo", 0, 3, MB), state);
        assertInstanceOf(FetchReply.Delayed.class, reply);
        DelayedResponse delayed = ((FetchReply.Delayed) reply).response();
        assertFalse(delayed.isDone(), "nothing at offset 3 yet");

        CompletableFuture<byte[]> awaited = CompletableFuture.supplyAsync(() -> {
            try {
                return delayed.await().toByteArray();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        Thread.sleep(50);
        byte[] fresh = TestBatches.batch(0, TS + 1000, "new1", "new2");
        log().append(fresh);
        state.delayed().maybeComplete(new PartitionLogs.Key("demo", 0));

        long released = System.nanoTime();
        byte[] body = awaited.get(2, TimeUnit.SECONDS);
        long wakeMs = (System.nanoTime() - released) / 1_000_000;
        FetchResp resp = parse((short) 11, body);
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(0, part.error());
        assertEquals(5L, part.highWatermark(), "LEO moved to 5 when the new batch landed");
        assertArrayEquals(fresh, part.records());
        assertTrue(wakeMs < 1500, "the append must wake the fetch promptly, took " + wakeMs + " ms");
    }

    @Test
    @DisplayName("delayed fetch: min_bytes unmet → the deadline returns what is there (nothing)")
    void delayedFetchExpiresAtTheDeadline() throws Exception {
        log().append(TestBatches.batch(0, TS, "a", "b", "c"));

        FetchReply reply = FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 120, 1, MB, "demo", 0, 3, MB), state);
        assertInstanceOf(FetchReply.Delayed.class, reply);
        DelayedResponse delayed = ((FetchReply.Delayed) reply).response();

        long start = System.nanoTime();
        byte[] body = delayed.await().toByteArray();
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        assertTrue(elapsedMs >= 80, "the wait should honour max_wait_ms, took only " + elapsedMs + " ms");
        assertTrue(elapsedMs < 2000, "the wait must be bounded by the deadline, took " + elapsedMs + " ms");

        FetchResp resp = parse((short) 11, body);
        PartResp part = resp.topics().get(0).partitions().get(0);
        assertEquals(0, part.error());
        assertEquals(3L, part.highWatermark());
        assertEquals(0, part.records().length);
    }

    @Test
    @DisplayName("min_bytes already available completes at registration — the answer is ready at once")
    void availableDataCompletesImmediately() throws IOException {
        log().append(TestBatches.batch(0, TS, "a", "b", "c"));
        FetchReply reply = FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 3000, 1, MB, "demo", 0, 0, MB), state);
        assertInstanceOf(FetchReply.Delayed.class, reply);
        DelayedResponse delayed = ((FetchReply.Delayed) reply).response();
        assertTrue(delayed.isDone(), "data was already there — watch() completes it at registration");
        FetchResp resp = parse((short) 11, delayed.await().toByteArray());
        assertTrue(resp.topics().get(0).partitions().get(0).records().length > 0);
    }

    @Test
    @DisplayName("only error partitions: answered immediately, no wait even when max_wait_ms is set")
    void errorOnlyAnswerIsImmediate() throws IOException {
        long start = System.nanoTime();
        FetchResp resp = parse((short) 11, bytes(FetchHandler.handle((short) 11,
                simpleRequest((short) 11, 5000, 1, MB, "ghost", 0, 0, MB), state)));
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        assertEquals(3, resp.topics().get(0).partitions().get(0).error());
        assertTrue(elapsedMs < 1000, "an all-error fetch must not sleep for max_wait_ms, took " + elapsedMs + " ms");
    }

    // ---- replication: replica_id and leadership ----------------------------------------

    @Test
    @DisplayName("a replica fetch (replica_id set) is served the batches — a follower is a consumer with a broker id")
    void replicaFetchIsServed() throws Exception {
        ClusterTopology topology = new ClusterTopology(
                List.of(new ClusterTopology.Node(1, "127.0.0.1", 9092),
                        new ClusterTopology.Node(2, "127.0.0.1", 9094)),
                1,
                Map.of(new ClusterTopology.TopicPartition("repl", 0),
                        new ClusterTopology.Assignment(2, List.of(2, 1))),
                1);
        try (BrokerState leader = new BrokerState(2, "127.0.0.1", 9094, "castle-cluster",
                new TopicCatalog(1), new PartitionLogs(tmp.resolve("node-2")), topology)) {
            leader.topics().create("repl", 1);
            byte[] batch = TestBatches.batch(0, TS, "a", "b", "c");
            leader.logs().getOrCreate("repl", 0).append(batch);

            FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                    request((short) 11, 1, 0, 0, MB, 0,
                            List.of(new TopicReq("repl", List.of(new PartReq(0, 0, MB))))), leader))));
            PartResp part = resp.topics().get(0).partitions().get(0);
            assertEquals(0, part.error());
            assertEquals(3L, part.highWatermark());
            assertEquals(-1, part.preferredReadReplica(), "replica fetch: no preferred read replica");
            assertArrayEquals(batch, part.records(), "the leader serves the follower the stored batches");
        }
    }

    @Test
    @DisplayName("a fetch for a partition this broker does not lead is NOT_LEADER_OR_FOLLOWER (6) — consumer or replica")
    void nonLeaderFetchIsError6() throws Exception {
        ClusterTopology topology = new ClusterTopology(
                List.of(new ClusterTopology.Node(1, "127.0.0.1", 9092),
                        new ClusterTopology.Node(2, "127.0.0.1", 9094)),
                1,
                Map.of(new ClusterTopology.TopicPartition("demo", 0),
                        new ClusterTopology.Assignment(1, List.of(1, 2))),
                1);
        try (BrokerState follower = new BrokerState(2, "127.0.0.1", 9094, "castle-cluster",
                new TopicCatalog(1), new PartitionLogs(tmp.resolve("node-2")), topology)) {
            follower.topics().create("demo", 1);

            for (int replicaId : new int[] {-1, 2}) {
                FetchResp resp = parse((short) 11, bytes(await(FetchHandler.handle((short) 11,
                        request((short) 11, replicaId, 0, 0, MB, 0,
                                List.of(new TopicReq("demo", List.of(new PartReq(0, 0, MB))))), follower))));
                assertEquals(0, resp.error(), "top-level error stays 0 — the partition carries the error");
                PartResp part = resp.topics().get(0).partitions().get(0);
                assertEquals(6, part.error(), "NOT_LEADER_OR_FOLLOWER for replica_id=" + replicaId);
                assertEquals(-1L, part.highWatermark());
                assertEquals(-1L, part.lastStableOffset());
                assertEquals(-1L, part.logStartOffset());
                assertEquals(-1, part.abortedTransactions());
                assertEquals(-1, part.preferredReadReplica());
                assertEquals(0, part.records().length);
            }
            assertFalse(Files.exists(tmp.resolve("node-2").resolve("demo-0")),
                    "a non-leader never opens or creates the partition log");
        }
    }
}
