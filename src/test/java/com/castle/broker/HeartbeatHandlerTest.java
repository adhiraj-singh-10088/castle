package com.castle.broker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Map;

import static com.castle.broker.GroupTestSupport.defaultProtocols;
import static com.castle.broker.GroupTestSupport.establish;
import static com.castle.broker.GroupTestSupport.heartbeat;
import static com.castle.broker.GroupTestSupport.heartbeatBytes;
import static com.castle.broker.GroupTestSupport.heartbeatRequest;
import static com.castle.broker.GroupTestSupport.join;
import static com.castle.broker.GroupTestSupport.joinReply;
import static com.castle.broker.GroupTestSupport.parseJoin;
import static com.castle.broker.GroupTestSupport.syncBytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Heartbeat v0–3: the version guards (throttle from v1, group_instance_id from v3),
 * the answers per group state (NONE in STABLE/COMPLETING_REBALANCE,
 * REBALANCE_IN_PROGRESS in PREPARING_REBALANCE), and the error shapes 24/25/22/82 in
 * Kafka's validation order — all pinned against reference Kafka 3.9 on 9093 (29 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=HeartbeatHandlerTest test}
 */
class HeartbeatHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws Exception {
        state = BrokerState.singleBroker("127.0.0.1", 0, tmp);
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    private void stableSingleMember(String groupId) {
        String member = establish(state, groupId);
        syncBytes(state, groupId, 1, member, Map.of(member, new byte[]{1, 2, 3}));
    }

    @Test
    @DisplayName("every version 0–3 answers 0 in STABLE; v0 has no throttle, v1+ write throttle 0")
    void stableAnswersZeroAcrossVersions() {
        stableSingleMember("g-hb-stable");
        String member = state.groups().describe("g-hb-stable").members().get(0).memberId();
        for (short version = 0; version <= 3; version++) {
            byte[] body = heartbeatBytes(state, version, "g-hb-stable", 1, member, null);
            assertEquals(0, heartbeat(state, version, "g-hb-stable", 1, member, null),
                    "Heartbeat v" + version + " in STABLE");
            // v0: 2 bytes (error only); v1+: 6 bytes (throttle + error).
            assertEquals(version >= 1 ? 6 : 2, body.length);
        }
    }

    @Test
    @DisplayName("COMPLETING_REBALANCE answers 0: consumers may heartbeat between JoinGroup and SyncGroup")
    void completingRebalanceAnswersZero() {
        String member = establish(state, "g-hb-completing");
        // No SyncGroup yet: the group is COMPLETING_REBALANCE after the join completed.
        assertEquals("CompletingRebalance", state.groups().describe("g-hb-completing").state());
        assertEquals(0, heartbeat(state, (short) 3, "g-hb-completing", 1, member, null));
        assertEquals("CompletingRebalance", state.groups().describe("g-hb-completing").state());
    }

    @Test
    @DisplayName("PREPARING_REBALANCE answers 27 REBALANCE_IN_PROGRESS to a known member's generation")
    void preparingRebalanceAnswersRebalanceInProgress() {
        String a = establish(state, "g-hb-prep");
        syncBytes(state, "g-hb-prep", 1, a, Map.of(a, new byte[]{1}));

        // A second member triggers a rebalance; its join waits for A to rejoin.
        GroupTestSupport.JoinResp bRequired = join(state, (short) 5, "g-hb-prep", "",
                defaultProtocols());
        assertEquals(79, bRequired.error());
        JoinGroupReply bJoin = joinReply(state, (short) 5, GroupTestSupport.joinRequest(
                (short) 5, "g-hb-prep", 30000, 10000, bRequired.memberId(), null, "consumer",
                defaultProtocols()));
        assertInstanceOf(JoinGroupReply.Delayed.class, bJoin);
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bJoin).response();

        assertEquals(27, heartbeat(state, (short) 3, "g-hb-prep", 1, a, null));
        assertEquals("PreparingRebalance", state.groups().describe("g-hb-prep").state());

        // A rejoins → generation 2, B's waiting join answers.
        GroupTestSupport.JoinResp aRejoin = join(state, (short) 5, "g-hb-prep", a,
                defaultProtocols());
        assertEquals(0, aRejoin.error());
        assertEquals(2, aRejoin.generationId());
        assertEquals(0, parseJoin((short) 5, GroupTestSupport.body(bWait.await())).error());
        // The new generation is COMPLETING_REBALANCE → heartbeats answer 0 again.
        assertEquals(0, heartbeat(state, (short) 3, "g-hb-prep", 2, a, null));
    }

    @Test
    @DisplayName("validation errors: 25 unknown group/member, 22 bad generation, 24 empty group id")
    void validationErrors() {
        stableSingleMember("g-hb-errors");
        String member = state.groups().describe("g-hb-errors").members().get(0).memberId();

        assertEquals(25, heartbeat(state, (short) 3, "no-such-group", 1, member, null));
        assertEquals(25, heartbeat(state, (short) 3, "g-hb-errors", 1, "ghost", null));
        assertEquals(22, heartbeat(state, (short) 3, "g-hb-errors", 99, member, null));
        assertEquals(24, heartbeat(state, (short) 3, "", 1, member, null));
        // A member id wins over a bad generation: validation checks the member first.
        assertEquals(25, heartbeat(state, (short) 3, "g-hb-errors", 99, "ghost", null));
        // A group_instance_id that does not map is an unknown member (25), not fencing.
        assertEquals(25, heartbeat(state, (short) 3, "g-hb-errors", 1, member, "no-such-instance"));
    }

    @Test
    @DisplayName("static membership: correct instance answers 0, another member's instance answers 82, unknown instance 25")
    void staticFencing() {
        // Two static members in one group, generation 2, STABLE.
        GroupTestSupport.JoinResp aFirst = joinWithStatic("g-hb-static", "", "inst-a");
        assertEquals(0, aFirst.error());
        assertEquals(1, aFirst.generationId());
        syncBytes(state, "g-hb-static", 1, aFirst.memberId(), Map.of(aFirst.memberId(), new byte[]{1}));

        // inst-b joins → rebalance; its join waits for inst-a to rejoin.
        JoinGroupReply bReply = joinReply(state, (short) 5, GroupTestSupport.joinRequest(
                (short) 5, "g-hb-static", 30000, 10000, "", "inst-b", "consumer", defaultProtocols()));
        assertInstanceOf(JoinGroupReply.Delayed.class, bReply);
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bReply).response();
        GroupTestSupport.JoinResp aRejoin = joinWithStatic("g-hb-static", aFirst.memberId(), "inst-a");
        assertEquals(0, aRejoin.error());
        assertEquals(2, aRejoin.generationId());
        GroupTestSupport.JoinResp bJoined = parseJoin((short) 5, GroupTestSupport.body(bWait.await()));
        assertEquals(0, bJoined.error());
        assertEquals(2, bJoined.generationId());
        syncBytes(state, "g-hb-static", 2, aRejoin.memberId(),
                Map.of(aRejoin.memberId(), new byte[]{1}, bJoined.memberId(), new byte[]{2}));

        assertEquals(0, heartbeat(state, (short) 3, "g-hb-static", 2, aRejoin.memberId(), "inst-a"));
        assertEquals(0, heartbeat(state, (short) 3, "g-hb-static", 2, bJoined.memberId(), "inst-b"));
        // Another member's instance is fencing (82); an unknown instance is unknown (25).
        assertEquals(82, heartbeat(state, (short) 3, "g-hb-static", 2, aRejoin.memberId(), "inst-b"));
        assertEquals(25, heartbeat(state, (short) 3, "g-hb-static", 2, aRejoin.memberId(), "inst-nope"));
        // v2 has no group_instance_id field; validation falls back to the member id alone.
        assertEquals(0, heartbeat(state, (short) 2, "g-hb-static", 2, aRejoin.memberId(), null));
    }

    private GroupTestSupport.JoinResp joinWithStatic(String groupId, String memberId,
            String instanceId) {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5, GroupTestSupport.joinRequest(
                (short) 5, groupId, 30000, 10000, memberId, instanceId, "consumer",
                defaultProtocols()), state);
        return parseJoin((short) 5, GroupTestSupport.body(((JoinGroupReply.Answer) reply).body()));
    }

    @Test
    @DisplayName("v3 adds group_instance_id (nullable); v0–2 omit it and still heartbeat a static member")
    void versionGuardsOnTheRequest() {
        String a = joinWithStatic("g-hb-guard", "", "inst-a").memberId();
        ByteBuffer v3 = heartbeatRequest((short) 3, "g-hb-guard", 1, a, "inst-a");
        ByteBuffer v2 = heartbeatRequest((short) 2, "g-hb-guard", 1, a, null);
        assertEquals(v2.remaining() + 2 + "inst-a".length(), v3.remaining());
        assertEquals(0, heartbeat(state, (short) 3, "g-hb-guard", 1, a, "inst-a"));
        assertEquals(0, heartbeat(state, (short) 2, "g-hb-guard", 1, a, null));
    }
}
