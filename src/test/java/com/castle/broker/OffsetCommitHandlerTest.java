package com.castle.broker;

import com.castle.protocol.ByteWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.castle.broker.GroupTestSupport.defaultProtocols;
import static com.castle.broker.GroupTestSupport.join;
import static com.castle.broker.GroupTestSupport.joinReply;
import static com.castle.broker.GroupTestSupport.joinRequest;
import static com.castle.broker.OffsetTestSupport.CommitPartition;
import static com.castle.broker.OffsetTestSupport.commitOne;
import static com.castle.broker.OffsetTestSupport.commitRequest;
import static com.castle.broker.OffsetTestSupport.completingGroup;
import static com.castle.broker.OffsetTestSupport.parseCommitResponse;
import static com.castle.broker.OffsetTestSupport.stableGroup;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OffsetCommit v2–7: version windows, the per-partition error shapes (no top-level
 * error in this API), Kafka's error precedence — unknown topic/partition (3) before
 * the coordinator verdict (22/25/27/82) before metadata too large (12) — and the
 * commits landing in the durable offset store. Semantics pinned on reference Kafka
 * 3.9 (9093, 30 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=OffsetCommitHandlerTest test}
 */
class OffsetCommitHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws Exception {
        state = BrokerState.singleBroker("127.0.0.1", 0, tmp);
        state.topics().create("demo", 2);
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    private OffsetStore.CommittedOffset stored(String group, String topic, int partition) {
        return state.offsets().offsets(group).get(new OffsetStore.TopicPartition(topic, partition));
    }

    // ---- version windows ---------------------------------------------------------------

    @Test
    @DisplayName("every version v2–7 parses its own fields and answers error 0 with the right prelude")
    void everyVersionParsesAndAnswersNone() throws Exception {
        for (short version = 2; version <= 7; version++) {
            String group = "group-v" + version;
            String metadata = "meta-v" + version;
            ByteBuffer body = commitRequest(version, group, -1, "", null, 12345L,
                    Map.of("demo", List.of(new CommitPartition(0, 10 + version, 7, metadata))));
            List<OffsetTestSupport.CommitTopicResp> resp = parseCommitResponse(version,
                    OffsetCommitHandler.handle(version, body, state));
            assertEquals(1, resp.size());
            assertEquals("demo", resp.get(0).name());
            assertEquals(0, resp.get(0).partitions().get(0).error(), "version " + version);
            assertEquals(0, resp.get(0).partitions().get(0).index());
            OffsetStore.CommittedOffset committed = stored(group, "demo", 0);
            assertEquals(10 + version, committed.offset());
            assertEquals(metadata, committed.metadata());
            // leader_epoch exists from v6 only; earlier versions default it to -1.
            assertEquals(version >= 6 ? 7 : -1, committed.leaderEpoch(), "epoch v" + version);
        }
    }

    @Test
    @DisplayName("null metadata is stored as the empty string, as the 9093 probe answered for OffsetFetch")
    void nullMetadataIsStoredAsEmpty() throws Exception {
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 5, -1, null));
        assertEquals("", stored("g", "demo", 0).metadata());
    }

    // ---- topic/partition validation ------------------------------------------------------

    @Test
    @DisplayName("unknown topic and unknown partition are 3, and an all-invalid request does not register the group")
    void unknownTopicAndPartitionAreError3() {
        assertEquals(3, commitOne(state, (short) 7, "g", -1, "", null, "ghost", 0, 1, -1, ""));
        assertEquals(3, commitOne(state, (short) 7, "g", -1, "", null, "demo", 9, 1, -1, ""));
        // KafkaApis rejects unknown partitions before the coordinator: the group must not appear.
        assertEquals("Dead", state.groups().describe("g").state());
        assertTrue(state.offsets().offsets("g").isEmpty());
    }

    @Test
    @DisplayName("a mixed request stores the valid partition and rejects the invalid one in request order")
    void mixedValidAndInvalidPartitions() {
        ByteWriter w = new ByteWriter();
        w.string("g").int32(-1).string("").string(null).int32(2);
        w.string("ghost").int32(1).int32(0).int64(1).int32(-1).string("");
        w.string("demo").int32(1).int32(1).int64(8).int32(-1).string("ok");
        List<OffsetTestSupport.CommitTopicResp> resp = parseCommitResponse((short) 7,
                OffsetCommitHandler.handle((short) 7, ByteBuffer.wrap(w.toByteArray()), state));
        assertEquals(2, resp.size());
        assertEquals("ghost", resp.get(0).name());
        assertEquals(3, resp.get(0).partitions().get(0).error());
        assertEquals("demo", resp.get(1).name());
        assertEquals(0, resp.get(1).partitions().get(0).error());
        assertEquals(8, stored("g", "demo", 1).offset());
    }

    @Test
    @DisplayName("empty group id is legal for OffsetCommit and stores under the empty key (9093 probe)")
    void emptyGroupIdIsAllowed() {
        assertEquals(0, commitOne(state, (short) 7, "", -1, "", null, "demo", 0, 3, -1, "empty"));
        assertEquals(3, stored("", "demo", 0).offset());
    }

    @Test
    @DisplayName("a negative array count answers an empty topics array instead of guessing")
    void malformedCountAnswersEmptyTopics() {
        ByteWriter w = new ByteWriter();
        w.string("g").int32(-1).string("").string(null).int32(-2);
        List<OffsetTestSupport.CommitTopicResp> resp = parseCommitResponse((short) 7,
                OffsetCommitHandler.handle((short) 7, ByteBuffer.wrap(w.toByteArray()), state));
        assertTrue(resp.isEmpty());
    }

    // ---- coordinator validation ------------------------------------------------------------

    @Test
    @DisplayName("simple commit (gen -1) on an unknown group is allowed and registers the group as Empty")
    void simpleCommitRegistersEmptyGroup() {
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 4, -1, ""));
        assertEquals("Empty", state.groups().describe("g").state());
        assertEquals(4, stored("g", "demo", 0).offset());
    }

    @Test
    @DisplayName("generation >= 0 on an unknown group is ILLEGAL_GENERATION (22)")
    void generationOnUnknownGroupIs22() {
        assertEquals(22, commitOne(state, (short) 7, "g", 5, "member-nope", null, "demo", 0, 1, -1, ""));
        assertNull(stored("g", "demo", 0));
    }

    @Test
    @DisplayName("a simple commit to a non-empty group is UNKNOWN_MEMBER_ID (25)")
    void simpleCommitOnNonEmptyGroupIs25() {
        stableGroup(state, "g");
        assertEquals(25, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 1, -1, ""));
        assertNull(stored("g", "demo", 0));
    }

    @Test
    @DisplayName("a member commit in STABLE with the current generation is accepted")
    void memberCommitInStableIsAccepted() {
        String memberId = stableGroup(state, "g");
        assertEquals(0, commitOne(state, (short) 7, "g", 1, memberId, null, "demo", 0, 33, 4, "m"));
        OffsetStore.CommittedOffset committed = stored("g", "demo", 0);
        assertEquals(33, committed.offset());
        assertEquals(4, committed.leaderEpoch());
        assertEquals("m", committed.metadata());
    }

    @Test
    @DisplayName("stale generation is 22, unknown member is 25 — member checked before generation")
    void staleGenerationAndUnknownMember() {
        String memberId = stableGroup(state, "g");
        assertEquals(22, commitOne(state, (short) 7, "g", 0, memberId, null, "demo", 0, 1, -1, ""));
        assertEquals(22, commitOne(state, (short) 7, "g", 2, memberId, null, "demo", 0, 1, -1, ""));
        assertEquals(25, commitOne(state, (short) 7, "g", 1, "member-other", null, "demo", 0, 1, -1, ""));
        // unknown member + stale generation: the member error wins (Kafka's validateCurrentMember first)
        assertEquals(25, commitOne(state, (short) 7, "g", 99, "member-other", null, "demo", 0, 1, -1, ""));
    }

    @Test
    @DisplayName("COMPLETING_REBALANCE answers REBALANCE_IN_PROGRESS (27)")
    void completingRebalanceIs27() {
        String memberId = completingGroup(state, "g");
        assertEquals(27, commitOne(state, (short) 7, "g", 1, memberId, null, "demo", 0, 1, -1, ""));
        assertNull(stored("g", "demo", 0));
    }

    @Test
    @DisplayName("PREPARING_REBALANCE still accepts a member commit and refreshes the heartbeat")
    void preparingRebalanceAcceptsCommit() throws Exception {
        String memberA = stableGroup(state, "g");
        // A second member joins: the group moves to PREPARING_REBALANCE while A has not rejoined.
        String pending = join(state, (short) 5, "g", "", defaultProtocols()).memberId();
        JoinGroupReply reply = joinReply(state, (short) 5,
                joinRequest((short) 5, "g", 30000, 10000, pending, null, "consumer", defaultProtocols()));
        assertInstanceOf(JoinGroupReply.Delayed.class, reply);
        assertEquals("PreparingRebalance", state.groups().describe("g").state());
        assertEquals(0, commitOne(state, (short) 7, "g", 1, memberA, null, "demo", 0, 6, -1, "during"));
        assertEquals(6, stored("g", "demo", 0).offset());
    }

    @Test
    @DisplayName("a static member commit checks the instance mapping: unmapped 25, wrong member 82, match 0")
    void staticMemberValidation() throws Exception {
        GroupTestSupport.JoinResp joined = GroupTestSupport.joinWithClient(state, "g", "",
                "inst-1", defaultProtocols(), "client", "/127.0.0.1");
        assertEquals(0, joined.error());
        String memberId = joined.memberId();
        GroupTestSupport.syncBytes(state, "g", 1, memberId, Map.of(memberId, new byte[] {1}));
        assertEquals("Stable", state.groups().describe("g").state());
        assertEquals(25, commitOne(state, (short) 7, "g", 1, memberId, "inst-unknown", "demo", 0, 1, -1, ""));
        assertEquals(82, commitOne(state, (short) 7, "g", 1, "member-other", "inst-1", "demo", 0, 1, -1, ""));
        assertEquals(0, commitOne(state, (short) 7, "g", 1, memberId, "inst-1", "demo", 0, 9, -1, ""));
        assertEquals(9, stored("g", "demo", 0).offset());
    }

    // ---- metadata length -------------------------------------------------------------------

    @Test
    @DisplayName("metadata 4096 characters is accepted, 4097 is OFFSET_METADATA_TOO_LARGE (12) and not stored")
    void metadataLengthBoundary() {
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 1, -1, "m".repeat(4096)));
        assertEquals(4096, stored("g", "demo", 0).metadata().length());
        assertEquals(12, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 2, -1, "m".repeat(4097)));
        assertEquals(1, stored("g", "demo", 0).offset());
    }

    @Test
    @DisplayName("one oversized metadata does not stop the other partition in the same request")
    void metadataTooLargeIsPerPartition() {
        ByteWriter w = new ByteWriter();
        w.string("g").int32(-1).string("").string(null).int32(1);
        w.string("demo").int32(2);
        w.int32(0).int64(1).int32(-1).string("m".repeat(4097));
        w.int32(1).int64(2).int32(-1).string("ok");
        List<OffsetTestSupport.CommitTopicResp> resp = parseCommitResponse((short) 7,
                OffsetCommitHandler.handle((short) 7, ByteBuffer.wrap(w.toByteArray()), state));
        assertEquals(12, resp.get(0).partitions().get(0).error());
        assertEquals(0, resp.get(0).partitions().get(1).error());
        assertNull(stored("g", "demo", 0));
        assertEquals(2, stored("g", "demo", 1).offset());
    }
}
