package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.record.DefaultRecord;
import com.castle.record.RecordBatch;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Produce v3–8 at the handler boundary: request parse, validation-before-append,
 * version-guarded response fields, the three acks behaviours, and the delayed
 * acks=-1 wait on durability.
 *
 * <p>Field values for the error and success shapes are the ones reference Kafka 3.9
 * returned to raw-frame probes on 9093: errors carry baseOffset -1 and
 * log_start_offset -1, record_errors is empty, error_message is null, throttle 0.
 *
 * <p>Run with: {@code mvn -q -Dtest=ProduceHandlerTest test}
 */
class ProduceHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws Exception {
        state = BrokerState.singleBroker("127.0.0.1", 9092, tmp);
        state.topics().create("demo", 1);
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    // ---- request/response builders ---------------------------------------------------

    private record PartitionData(int index, byte[] records) {
    }

    private record TopicData(String name, List<PartitionData> partitions) {
    }

    private static ByteBuffer produceRequest(String transactionalId, int acks, int timeoutMs,
            TopicData... topics) {
        ByteWriter w = new ByteWriter();
        w.string(transactionalId);
        w.int16(acks);
        w.int32(timeoutMs);
        w.int32(topics.length);
        for (TopicData topic : topics) {
            w.string(topic.name());
            w.int32(topic.partitions().size());
            for (PartitionData partition : topic.partitions()) {
                w.int32(partition.index());
                if (partition.records() == null) {
                    w.int32(-1);
                } else {
                    w.int32(partition.records().length);
                    w.raw(partition.records());
                }
            }
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private record PartitionAnswer(int index, short error, long baseOffset, long logAppendTime,
            long logStartOffset, int recordErrors, String errorMessage) {
    }

    private record TopicAnswer(String name, List<PartitionAnswer> partitions) {
    }

    private record ProduceAnswer(List<TopicAnswer> topics, int throttleTimeMs) {
    }

    /** Decodes a response body for versions 3–8, asserting the body is consumed to the byte. */
    private static ProduceAnswer decode(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        List<TopicAnswer> topics = new ArrayList<>();
        int topicCount = r.arrayCount();
        for (int t = 0; t < topicCount; t++) {
            String name = r.string();
            int partitionCount = r.arrayCount();
            List<PartitionAnswer> parts = new ArrayList<>();
            for (int p = 0; p < partitionCount; p++) {
                int index = r.int32();
                short error = r.int16();
                long baseOffset = r.int64();
                long logAppendTime = r.int64();
                long logStartOffset = -1;
                int recordErrors = 0;
                String errorMessage = null;
                if (version >= 5) {
                    logStartOffset = r.int64();
                }
                if (version >= 8) {
                    recordErrors = r.arrayCount();
                    for (int e = 0; e < recordErrors; e++) {
                        r.int32();
                        r.string();
                    }
                    errorMessage = r.string();
                }
                parts.add(new PartitionAnswer(index, error, baseOffset, logAppendTime,
                        logStartOffset, recordErrors, errorMessage));
            }
            topics.add(new TopicAnswer(name, parts));
        }
        int throttle = r.int32();
        assertEquals(0, r.remaining(), "response body has unread bytes");
        return new ProduceAnswer(topics, throttle);
    }

    private static byte[] body(ProduceReply reply) throws IOException {
        return switch (reply) {
            case ProduceReply.Answer answer -> answer.body();
            case ProduceReply.Silent silent -> throw new AssertionError("expected a response, got Silent");
            case ProduceReply.Delayed delayed -> delayed.response().await().toByteArray();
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

    // ---- success path ------------------------------------------------------------------

    @Test
    @DisplayName("acks=1 v8: the batch lands in the log and the response carries its assigned baseOffset")
    void acksOneAppendsAndAnswers() throws IOException {
        byte[] batch = TestBatches.batch(0, 1000L, "a", "b", "c");

        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000, new TopicData("demo", List.of(new PartitionData(0, batch)))),
                state)));

        assertEquals(1, answer.topics().size());
        assertEquals("demo", answer.topics().get(0).name());
        PartitionAnswer part = answer.topics().get(0).partitions().get(0);
        assertEquals(0, part.index());
        assertEquals(ErrorCode.NONE.code(), part.error());
        assertEquals(0L, part.baseOffset());
        assertEquals(-1L, part.logAppendTime());
        assertEquals(0L, part.logStartOffset());
        assertEquals(0, part.recordErrors());
        assertNull(part.errorMessage());
        assertEquals(0, answer.throttleTimeMs());
        assertEquals(3, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("a second produce continues the offset sequence: baseOffset 3 after a 3-record batch")
    void offsetsContinueAcrossRequests() throws IOException {
        byte[] batch = TestBatches.batch(0, 1000L, "a", "b", "c");
        for (int i = 0; i < 2; i++) {
            ProduceReply reply = ProduceHandler.handle((short) 8,
                    produceRequest(null, 1, 3000, new TopicData("demo", List.of(new PartitionData(0, batch)))),
                    state);
            PartitionAnswer part = decode((short) 8, body(reply)).topics().get(0).partitions().get(0);
            assertEquals(i * 3L, part.baseOffset());
        }
        assertEquals(6, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("v3–v8 responses parse to the byte: version guards match the ProduceResponse schema")
    void versionGuardsMatchTheSchema() throws IOException {
        for (short version = 3; version <= 8; version++) {
            ProduceAnswer answer = decode(version, body(ProduceHandler.handle(version,
                    produceRequest(null, 1, 3000,
                            new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "x"))))),
                    state)));
            PartitionAnswer part = answer.topics().get(0).partitions().get(0);
            assertEquals(ErrorCode.NONE.code(), part.error(), "v" + version);
            assertEquals(-1L, part.logAppendTime(), "v" + version);
            assertEquals(version >= 5 ? 0L : -1L, part.logStartOffset(), "v" + version);
            assertEquals(0, part.recordErrors(), "v" + version);
            assertNull(part.errorMessage(), "v" + version);
            assertEquals(0, answer.throttleTimeMs(), "v" + version);
        }
    }

    @Test
    @DisplayName("a partition entry may carry several batches: all append in order, baseOffset is the first")
    void multipleBatchesAppendInOrder() throws IOException {
        byte[] first = TestBatches.batch(0, 1000L, "a", "b", "c");
        byte[] second = TestBatches.batch(0, 1000L, "d", "e");

        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000,
                        new TopicData("demo", List.of(new PartitionData(0, concat(first, second))))),
                state)));

        assertEquals(0L, answer.topics().get(0).partitions().get(0).baseOffset());
        PartitionLog log = state.logs().getOrCreate("demo", 0);
        assertEquals(5, log.nextOffset());
        assertEquals(3L, log.read(3).baseOffset(), "the second batch was assigned offset 3");
        assertTrue(log.read(3).verifyCrc());
    }

    @Test
    @DisplayName("responses mirror the request's topic and partition order, each partition at its own offset")
    void responseMirrorsRequestOrder() throws IOException {
        state.topics().create("alpha", 2);
        byte[] batch = TestBatches.batch(0, 1000L, "a", "b", "c");

        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000,
                        new TopicData("alpha", List.of(new PartitionData(1, batch), new PartitionData(0, batch))),
                        new TopicData("demo", List.of(new PartitionData(0, batch)))),
                state)));

        assertEquals("alpha", answer.topics().get(0).name());
        assertEquals(1, answer.topics().get(0).partitions().get(0).index());
        assertEquals(0, answer.topics().get(0).partitions().get(1).index());
        assertEquals("demo", answer.topics().get(1).name());
        for (TopicAnswer topic : answer.topics()) {
            for (PartitionAnswer part : topic.partitions()) {
                assertEquals(0L, part.baseOffset());
            }
        }
        // Each partition has its own LEO: a second batch to alpha-0 starts at 3.
        ProduceAnswer again = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000, new TopicData("alpha", List.of(new PartitionData(0, batch)))),
                state)));
        assertEquals(3L, again.topics().get(0).partitions().get(0).baseOffset());
        assertEquals(3, state.logs().getOrCreate("alpha", 1).nextOffset());
    }

    @Test
    @DisplayName("a non-null transactional_id is parsed and ignored — transactions are out of scope")
    void transactionalIdIsParsedAndIgnored() throws IOException {
        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest("txn-1", 1, 3000,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a"))))),
                state)));
        assertEquals(ErrorCode.NONE.code(), answer.topics().get(0).partitions().get(0).error());
    }

    // ---- acks ------------------------------------------------------------------------

    @Test
    @DisplayName("acks=0: the batch is appended and the reply is Silent — nothing on the wire")
    void acksZeroAppendsSilently() throws IOException {
        ProduceReply reply = ProduceHandler.handle((short) 8,
                produceRequest(null, 0, 3000,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a", "b"))))),
                state);
        assertInstanceOf(ProduceReply.Silent.class, reply);
        assertEquals(2, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("acks=-1: fsync per batch makes durability hold on append, so the delayed answer is ready at once")
    void acksAllCompletesImmediatelyUnderTheDefaultPolicy() throws IOException {
        ProduceReply reply = ProduceHandler.handle((short) 8,
                produceRequest(null, -1, 5000,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a", "b"))))),
                state);
        assertInstanceOf(ProduceReply.Delayed.class, reply);
        DelayedResponse delayed = ((ProduceReply.Delayed) reply).response();
        assertTrue(delayed.isDone(), "durableOffset already passed the batch before the handler returned");
        PartitionAnswer part = decode((short) 8, delayed.await().toByteArray()).topics().get(0).partitions().get(0);
        assertEquals(ErrorCode.NONE.code(), part.error());
        assertEquals(0L, part.baseOffset());
    }

    @Test
    @DisplayName("acks=-1 waits for durability: a 2-batch flush interval holds the answer until the force")
    void acksAllWaitsForDurability() throws IOException {
        state.close();
        state = new BrokerState(1, "127.0.0.1", 9092, "castle-test", new TopicCatalog(1),
                new PartitionLogs(tmp, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 2));
        state.topics().create("demo", 1);

        ProduceReply held = ProduceHandler.handle((short) 8,
                produceRequest(null, -1, 5000,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a", "b"))))),
                state);
        assertInstanceOf(ProduceReply.Delayed.class, held);
        DelayedResponse delayed = ((ProduceReply.Delayed) held).response();
        assertFalse(delayed.isDone(), "one append at interval 2 has not forced the log yet");
        assertEquals(0L, state.logs().getOrCreate("demo", 0).durableOffset());
        assertEquals(2, state.logs().getOrCreate("demo", 0).nextOffset());

        ProduceReply second = ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "c", "d"))))),
                state);
        assertInstanceOf(ProduceReply.Answer.class, second);
        assertTrue(delayed.isDone(), "the second append reached the flush interval and forced both batches");
        assertEquals(4L, state.logs().getOrCreate("demo", 0).durableOffset());

        PartitionAnswer part = decode((short) 8, delayed.await().toByteArray()).topics().get(0).partitions().get(0);
        assertEquals(ErrorCode.NONE.code(), part.error());
        assertEquals(0L, part.baseOffset());
    }

    @Test
    @DisplayName("acks=-1 times out with REQUEST_TIMED_OUT when durability never catches up")
    void acksAllTimesOut() throws IOException {
        state.close();
        state = new BrokerState(1, "127.0.0.1", 9092, "castle-test", new TopicCatalog(1),
                new PartitionLogs(tmp, PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, 2));
        state.topics().create("demo", 1);

        ProduceReply held = ProduceHandler.handle((short) 8,
                produceRequest(null, -1, 60,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a", "b"))))),
                state);
        assertInstanceOf(ProduceReply.Delayed.class, held);
        DelayedResponse delayed = ((ProduceReply.Delayed) held).response();

        long start = System.nanoTime();
        byte[] timeoutBody = delayed.await().toByteArray();
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        assertTrue(elapsedMs <= 2000, "the wait is bounded by the request's timeout, took " + elapsedMs + " ms");

        ProduceAnswer answer = decode((short) 8, timeoutBody);
        PartitionAnswer part = answer.topics().get(0).partitions().get(0);
        assertEquals(ErrorCode.REQUEST_TIMED_OUT.code(), part.error());
        assertEquals(-1L, part.baseOffset());
        assertEquals(-1L, part.logStartOffset());
        assertNull(part.errorMessage());
        assertEquals(0, answer.throttleTimeMs());
        // The batch was appended before the wait; the timeout is about durability, not the append.
        assertEquals(2, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    // ---- validation --------------------------------------------------------------------

    @Test
    @DisplayName("unknown topic or out-of-range partition is error 3, baseOffset -1, no log directory")
    void unknownTopicOrPartition() throws IOException {
        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000,
                        new TopicData("ghost", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a")))),
                        new TopicData("demo", List.of(new PartitionData(1, TestBatches.batch(0, 1000L, "a"))))),
                state)));

        PartitionAnswer ghost = answer.topics().get(0).partitions().get(0);
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(), ghost.error());
        assertEquals(-1L, ghost.baseOffset());
        assertEquals(-1L, ghost.logStartOffset());
        assertNull(ghost.errorMessage());
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(),
                answer.topics().get(1).partitions().get(0).error());
        assertFalse(Files.exists(tmp.resolve("ghost-0")));
        assertEquals(0, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("a batch that fails CRC-32C is CORRUPT_MESSAGE before anything is appended")
    void corruptBatchIsRejected() throws IOException {
        byte[] corrupt = TestBatches.batch(0, 1000L, "a", "b", "c");
        corrupt[corrupt.length - 1] ^= 0x01;

        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000, new TopicData("demo", List.of(new PartitionData(0, corrupt)))),
                state)));

        PartitionAnswer part = answer.topics().get(0).partitions().get(0);
        assertEquals(ErrorCode.CORRUPT_MESSAGE.code(), part.error());
        assertEquals(-1L, part.baseOffset());
        assertEquals(0, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("a bad second batch rejects the whole entry: validation runs before any append")
    void corruptSecondBatchLeavesNoPartialWrite() throws IOException {
        byte[] first = TestBatches.batch(0, 1000L, "a", "b");
        byte[] second = TestBatches.batch(0, 1000L, "c");
        second[second.length - 1] ^= 0x01;

        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 1, 3000,
                        new TopicData("demo", List.of(new PartitionData(0, concat(first, second))))),
                state)));

        assertEquals(ErrorCode.CORRUPT_MESSAGE.code(), answer.topics().get(0).partitions().get(0).error());
        assertEquals(0, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("a null or empty records field is CORRUPT_MESSAGE — there is no batch to append")
    void nullOrEmptyRecordsIsCorrupt() throws IOException {
        for (byte[] records : new byte[][] {null, new byte[0]}) {
            ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                    produceRequest(null, 1, 3000, new TopicData("demo", List.of(new PartitionData(0, records)))),
                    state)));
            assertEquals(ErrorCode.CORRUPT_MESSAGE.code(), answer.topics().get(0).partitions().get(0).error());
        }
        assertEquals(0, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("an acks value other than -1/0/1 is INVALID_REQUIRED_ACKS (21) per partition, no append")
    void invalidAcksIsError21() throws IOException {
        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                produceRequest(null, 2, 3000,
                        new TopicData("demo", List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a"))))),
                state)));
        PartitionAnswer part = answer.topics().get(0).partitions().get(0);
        assertEquals(ErrorCode.INVALID_REQUIRED_ACKS.code(), part.error());
        assertEquals(-1L, part.baseOffset());
        assertEquals(0, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("concurrent producers to one partition get unique consecutive offsets — the partition monitor holds")
    void concurrentProducersGetUniqueOffsets() throws Exception {
        int threads = 8;
        int perThread = 25;
        int total = threads * perThread;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        List<Long> assigned = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int t = 0; t < threads; t++) {
            int thread = t;
            Thread.ofVirtual().start(() -> {
                try {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        byte[] batch = TestBatches.batch(0, 1000L, "t" + thread + "-" + i);
                        ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                                produceRequest(null, 1, 3000,
                                        new TopicData("demo", List.of(new PartitionData(0, batch)))),
                                state)));
                        assigned.add(answer.topics().get(0).partitions().get(0).baseOffset());
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertTrue(done.await(30, TimeUnit.SECONDS), "all producer threads finish");
        if (failure.get() != null) {
            throw new AssertionError("a producer thread failed", failure.get());
        }

        assertEquals(total, assigned.size());
        List<Long> sorted = new ArrayList<>(assigned);
        Collections.sort(sorted);
        for (int i = 0; i < total; i++) {
            assertEquals(i, sorted.get(i).longValue(),
                    "assigned offsets must be exactly 0.." + (total - 1));
        }
        PartitionLog log = state.logs().getOrCreate("demo", 0);
        assertEquals(total, log.nextOffset());
        for (long offset = 0; offset < total; offset++) {
            DefaultRecord record = log.read(offset).records().get(0);
            assertEquals(offset, record.offset());
            assertTrue(record.valueAsString().startsWith("t"));
        }
    }

    @Test
    @DisplayName("a records length that runs past the frame is CORRUPT_MESSAGE, not an unchecked crash")
    void recordsLengthPastTheFrameIsCorrupt() throws IOException {
        ByteWriter w = new ByteWriter();
        w.string(null).int16(1).int32(3000);
        w.int32(1).string("demo").int32(1).int32(0).int32(9999).raw(new byte[8]);

        ProduceAnswer answer = decode((short) 8,
                body(ProduceHandler.handle((short) 8, ByteBuffer.wrap(w.toByteArray()), state)));

        assertEquals(1, answer.topics().get(0).partitions().size());
        assertEquals(ErrorCode.CORRUPT_MESSAGE.code(), answer.topics().get(0).partitions().get(0).error());
        assertEquals(0, state.logs().getOrCreate("demo", 0).nextOffset());
    }

    @Test
    @DisplayName("a produce for a partition this broker does not lead is NOT_LEADER_OR_FOLLOWER (6) — never appended locally")
    void produceToNonLeaderIsError6() throws Exception {
        ClusterTopology topology = new ClusterTopology(
                List.of(new ClusterTopology.Node(1, "127.0.0.1", 9092),
                        new ClusterTopology.Node(2, "127.0.0.1", 9094)),
                1,
                Map.of(new ClusterTopology.TopicPartition("repl", 0),
                        new ClusterTopology.Assignment(1, List.of(1, 2))),
                1);
        try (BrokerState follower = new BrokerState(2, "127.0.0.1", 9094, "castle-cluster",
                new TopicCatalog(1), new PartitionLogs(tmp.resolve("node-2")), topology)) {
            follower.topics().create("repl", 1);

            ProduceAnswer answer = decode((short) 8, body(ProduceHandler.handle((short) 8,
                    produceRequest(null, 1, 3000,
                            new TopicData("repl",
                                    List.of(new PartitionData(0, TestBatches.batch(0, 1000L, "a"))))),
                    follower)));
            PartitionAnswer part = answer.topics().get(0).partitions().get(0);
            assertEquals(ErrorCode.NOT_LEADER_OR_FOLLOWER.code(), part.error());
            assertEquals(-1L, part.baseOffset());
            assertEquals(-1L, part.logStartOffset());
            assertNull(part.errorMessage());
            assertFalse(Files.exists(tmp.resolve("node-2").resolve("repl-0")),
                    "a non-leader never opens or creates the partition log");
        }
    }
}
