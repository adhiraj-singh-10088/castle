package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SyncGroup v0–3: the leader's assignment map is stored opaquely and relayed to each
 * member byte-for-byte; a follower's request waits for the leader and is answered
 * through a delayed response; the error shapes (22, 24, 25, 27, empty assignment)
 * match Kafka 3.9's responses pinned on 9093 (28 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=SyncGroupHandlerTest test}
 */
class SyncGroupHandlerTest {

    private static final String PROTOCOL_TYPE = "consumer";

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

    // ---- builders and parsers --------------------------------------------------------

    private record Proto(String name, byte[] metadata) {
    }

    private static List<Proto> protocols() {
        return List.of(new Proto("range", "range-metadata".getBytes(StandardCharsets.UTF_8)));
    }

    private static ByteBuffer joinRequest(short version, String groupId, int rebalanceTimeoutMs,
            String memberId, String groupInstanceId) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        w.int32(30000);
        if (version >= 1) {
            w.int32(rebalanceTimeoutMs);
        }
        w.string(memberId);
        if (version >= 5) {
            w.string(groupInstanceId);
        }
        w.string(PROTOCOL_TYPE);
        List<Proto> protocols = protocols();
        w.int32(protocols.size());
        for (Proto protocol : protocols) {
            w.string(protocol.name());
            w.int32(protocol.metadata().length).raw(protocol.metadata());
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private record JoinResp(int error, int generationId, String protocolName, String leader,
            String memberId) {
    }

    private static JoinResp parseJoin(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 2) {
            assertEquals(0, r.int32());
        }
        int error = r.int16();
        int generation = r.int32();
        String protocolName = r.string();
        String leader = r.string();
        String memberId = r.string();
        int count = r.arrayCount();
        for (int i = 0; i < count; i++) {
            r.string();
            if (version >= 5) {
                r.string();
            }
            int length = r.int32();
            r.bytes(length);
        }
        assertEquals(0, r.remaining());
        return new JoinResp(error, generation, protocolName, leader, memberId);
    }

    private record Assign(String memberId, byte[] bytes) {
    }

    private static ByteBuffer syncRequest(short version, String groupId, int generationId,
            String memberId, String groupInstanceId, List<Assign> assignments) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        w.int32(generationId);
        w.string(memberId);
        if (version >= 3) {
            w.string(groupInstanceId);
        }
        w.int32(assignments.size());
        for (Assign assignment : assignments) {
            w.string(assignment.memberId());
            w.int32(assignment.bytes().length).raw(assignment.bytes());
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private record SyncResp(int error, byte[] assignment) {
    }

    private static SyncResp parseSync(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 1) {
            assertEquals(0, r.int32());                  // throttle_time_ms
        }
        int error = r.int16();
        int length = r.int32();
        byte[] assignment = length > 0 ? r.bytes(length) : new byte[0];
        assertEquals(0, r.remaining());
        return new SyncResp(error, assignment);
    }

    private byte[] replyBytes(SyncGroupReply reply) throws IOException {
        assertTrue(reply instanceof SyncGroupReply.Answer);
        return ((SyncGroupReply.Answer) reply).body().toByteArray();
    }

    /** A single-member group at generation 1 via the v3 one-request join; returns the member id. */
    private String singleMember(String groupId) throws IOException {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 3,
                joinRequest((short) 3, groupId, 60000, "", null), state);
        JoinResp joined = parseJoin((short) 3,
                ((JoinGroupReply.Answer) reply).body().toByteArray());
        assertEquals(0, joined.error());
        assertEquals(1, joined.generationId());
        return joined.memberId();
    }

    /** A two-member group at generation 2: A is leader, B is the second member. */
    private GroupMembers twoMembers(String groupId) throws IOException {
        JoinGroupReply aFirstReply = JoinGroupHandler.handle((short) 5,
                joinRequest((short) 5, groupId, 60000, "", null), state);
        JoinResp aFirst = parseJoin((short) 5, ((JoinGroupReply.Answer) aFirstReply).body().toByteArray());
        assertEquals(79, aFirst.error());
        JoinGroupReply aJoinReply = JoinGroupHandler.handle((short) 5,
                joinRequest((short) 5, groupId, 60000, aFirst.memberId(), null), state);
        JoinResp aJoin = parseJoin((short) 5, ((JoinGroupReply.Answer) aJoinReply).body().toByteArray());
        assertEquals(1, aJoin.generationId());

        JoinResp bFirst = parseJoin((short) 5, ((JoinGroupReply.Answer) JoinGroupHandler.handle(
                (short) 5, joinRequest((short) 5, groupId, 60000, "", null), state)).body().toByteArray());
        assertEquals(79, bFirst.error());
        JoinGroupReply bRejoin = JoinGroupHandler.handle((short) 5,
                joinRequest((short) 5, groupId, 60000, bFirst.memberId(), null), state);
        assertTrue(bRejoin instanceof JoinGroupReply.Delayed);
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bRejoin).response();

        JoinGroupReply aRejoin = JoinGroupHandler.handle((short) 5,
                joinRequest((short) 5, groupId, 60000, aJoin.memberId(), null), state);
        JoinResp aLeader = parseJoin((short) 5, ((JoinGroupReply.Answer) aRejoin).body().toByteArray());
        assertEquals(2, aLeader.generationId());
        assertEquals(aJoin.memberId(), aLeader.leader());

        JoinResp bJoined = parseJoin((short) 5, bWait.await().toByteArray());
        assertEquals(0, bJoined.error());
        assertEquals(aJoin.memberId(), bJoined.leader());
        assertEquals(bFirst.memberId(), bJoined.memberId());
        return new GroupMembers(aJoin.memberId(), bJoined.memberId(), 2);
    }

    private record GroupMembers(String leader, String follower, int generation) {
    }

    // ---- relay -------------------------------------------------------------------------

    @Test
    @DisplayName("v0–3: the leader's assignment bytes come back byte-for-byte, with throttle only from v1")
    void leaderAssignmentRelayedUnchanged() throws IOException {
        byte[] blob = new byte[]{0, 1, 2, (byte) 0xFF, 7, 0, 0, 0};
        for (short version = 0; version <= 3; version++) {
            String group = "g-sync-v" + version;
            String member = singleMember(group);
            SyncGroupReply reply = SyncGroupHandler.handle(version,
                    syncRequest(version, group, 1, member, null,
                            List.of(new Assign(member, blob))), state);
            SyncResp resp = parseSync(version, replyBytes(reply));
            assertEquals(0, resp.error());
            assertArrayEquals(blob, resp.assignment());
        }
    }

    @Test
    @DisplayName("followers wait for the leader; their assignment arrives unchanged, the leader's own is echoed")
    void followerWaitsForLeader() throws IOException {
        GroupMembers members = twoMembers("g-sync-two");
        byte[] leaderBlob = "leader-assignment".getBytes(StandardCharsets.UTF_8);
        byte[] followerBlob = "follower-assignment".getBytes(StandardCharsets.UTF_8);

        SyncGroupReply followerReply = SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, "g-sync-two", members.generation(), members.follower(), null,
                        List.of()), state);
        assertTrue(followerReply instanceof SyncGroupReply.Delayed);
        DelayedResponse followerWait = ((SyncGroupReply.Delayed) followerReply).response();
        assertFalse(followerWait.isDone());

        SyncGroupReply leaderReply = SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, "g-sync-two", members.generation(), members.leader(), null,
                        List.of(new Assign(members.leader(), leaderBlob),
                                new Assign(members.follower(), followerBlob))), state);
        SyncResp leaderResp = parseSync((short) 3, replyBytes(leaderReply));
        assertEquals(0, leaderResp.error());
        assertArrayEquals(leaderBlob, leaderResp.assignment());

        SyncResp followerResp = parseSync((short) 3, followerWait.await().toByteArray());
        assertEquals(0, followerResp.error());
        assertArrayEquals(followerBlob, followerResp.assignment(),
                "the follower's bytes pass through untouched");
    }

    @Test
    @DisplayName("a member missing from the leader's map gets an empty assignment (Kafka fills it in)")
    void missingMemberGetsEmptyAssignment() throws IOException {
        GroupMembers members = twoMembers("g-sync-missing");
        SyncGroupReply followerReply = SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, "g-sync-missing", members.generation(), members.follower(), null,
                        List.of()), state);
        DelayedResponse followerWait = ((SyncGroupReply.Delayed) followerReply).response();

        SyncResp leaderResp = parseSync((short) 3, replyBytes(SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, "g-sync-missing", members.generation(), members.leader(), null,
                        List.of(new Assign(members.follower(), new byte[]{9}))), state)));
        assertEquals(0, leaderResp.error());
        assertEquals(0, leaderResp.assignment().length, "the leader was omitted, so its blob is empty");

        SyncResp followerResp = parseSync((short) 3, followerWait.await().toByteArray());
        assertEquals(0, followerResp.error());
        assertArrayEquals(new byte[]{9}, followerResp.assignment());
    }

    @Test
    @DisplayName("a SyncGroup in STABLE returns the stored assignment (re-sync path)")
    void stableResyncReturnsStoredAssignment() throws IOException {
        String group = "g-sync-stable";
        String member = singleMember(group);
        byte[] blob = new byte[]{4, 5, 6};
        SyncGroupReply first = SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, group, 1, member, null, List.of(new Assign(member, blob))), state);
        assertEquals(0, parseSync((short) 3, replyBytes(first)).error());

        SyncGroupReply again = SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, group, 1, member, null, List.of()), state);
        SyncResp resp = parseSync((short) 3, replyBytes(again));
        assertEquals(0, resp.error());
        assertArrayEquals(blob, resp.assignment());
    }

    // ---- error shapes ------------------------------------------------------------------

    @Test
    @DisplayName("errors: 25 unknown group/member, 22 wrong generation, 24 invalid group id — empty assignment")
    void errorShapes() throws IOException {
        SyncResp missingGroup = parseSync((short) 3, replyBytes(SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, "g-absent", 1, "member-x", null, List.of()), state)));
        assertEquals(25, missingGroup.error());
        assertEquals(0, missingGroup.assignment().length);

        String group = "g-sync-errors";
        String member = singleMember(group);
        SyncResp missingMember = parseSync((short) 3, replyBytes(SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, group, 1, "member-x", null, List.of()), state)));
        assertEquals(25, missingMember.error());
        assertEquals(0, missingMember.assignment().length);

        SyncResp wrongGeneration = parseSync((short) 3, replyBytes(SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, group, 5, member, null, List.of()), state)));
        assertEquals(22, wrongGeneration.error());
        assertEquals(0, wrongGeneration.assignment().length);

        SyncResp invalidGroup = parseSync((short) 3, replyBytes(SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, "", 1, member, null, List.of()), state)));
        assertEquals(24, invalidGroup.error());
        assertEquals(0, invalidGroup.assignment().length);
    }

    @Test
    @DisplayName("error 27 REBALANCE_IN_PROGRESS: a member syncs while another join has the group in PREPARING_REBALANCE")
    void syncDuringRebalanceIsRejected() throws IOException {
        String group = "g-sync-rebalancing";
        JoinResp a = parseJoin((short) 3, ((JoinGroupReply.Answer) JoinGroupHandler.handle((short) 3,
                joinRequest((short) 3, group, 120, "", null), state)).body().toByteArray());
        assertEquals(1, a.generationId());
        JoinResp bFirst = parseJoin((short) 5, ((JoinGroupReply.Answer) JoinGroupHandler.handle(
                (short) 5, joinRequest((short) 5, group, 120, "", null), state)).body().toByteArray());
        JoinGroupReply bRejoin = JoinGroupHandler.handle((short) 5,
                joinRequest((short) 5, group, 120, bFirst.memberId(), null), state);
        assertTrue(bRejoin instanceof JoinGroupReply.Delayed);

        SyncResp duringRebalance = parseSync((short) 3, replyBytes(SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, group, 1, a.memberId(), null, List.of()), state)));
        assertEquals(27, duringRebalance.error());

        // Drain the pending join so the short rebalance timeout does not leak past the test.
        ((JoinGroupReply.Delayed) bRejoin).response().await();
    }
}
