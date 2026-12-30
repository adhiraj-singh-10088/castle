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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JoinGroup v0–5: the two-request KIP-394 handshake (MEMBER_ID_REQUIRED), the member
 * id / generation / leader response, the members list the leader receives, protocol
 * selection, the multi-member rebalance with its delayed response, and the error
 * shapes for 23/24/25/26 pinned against reference Kafka 3.9 on 9093 (28 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=JoinGroupHandlerTest test}
 */
class JoinGroupHandlerTest {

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

    private static Proto proto(String name, String metadata) {
        return new Proto(name, metadata.getBytes(StandardCharsets.UTF_8));
    }

    private static List<Proto> defaultProtocols() {
        return List.of(proto("range", "range-metadata"), proto("roundrobin", "rr-metadata"));
    }

    private static ByteBuffer request(short version, String groupId, int sessionTimeoutMs,
            int rebalanceTimeoutMs, String memberId, String groupInstanceId, String protocolType,
            List<Proto> protocols) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        w.int32(sessionTimeoutMs);
        if (version >= 1) {
            w.int32(rebalanceTimeoutMs);
        }
        w.string(memberId);
        if (version >= 5) {
            w.string(groupInstanceId);
        }
        w.string(protocolType);
        w.int32(protocols.size());
        for (Proto protocol : protocols) {
            w.string(protocol.name());
            w.int32(protocol.metadata().length).raw(protocol.metadata());
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private static ByteBuffer simpleRequest(short version, String groupId, String memberId,
            List<Proto> protocols) {
        return request(version, groupId, 30000, 60000, memberId, null, PROTOCOL_TYPE, protocols);
    }

    private record MemberResp(String memberId, String groupInstanceId, byte[] metadata) {
    }

    private record JoinResp(int error, int generationId, String protocolName, String leader,
            String memberId, List<MemberResp> members) {
    }

    private static JoinResp parse(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 2) {
            assertEquals(0, r.int32());                  // throttle_time_ms
        }
        int error = r.int16();
        int generationId = r.int32();
        String protocolName = r.string();
        String leader = r.string();
        String memberId = r.string();
        int count = r.arrayCount();
        List<MemberResp> members = new ArrayList<>(Math.max(count, 0));
        for (int i = 0; i < count; i++) {
            String id = r.string();
            String instanceId = version >= 5 ? r.string() : null;
            int length = r.int32();
            byte[] metadata = r.bytes(length);
            members.add(new MemberResp(id, instanceId, metadata));
        }
        assertEquals(0, r.remaining());
        return new JoinResp(error, generationId, protocolName, leader, memberId, members);
    }

    private byte[] answered(short version, String groupId, String memberId, List<Proto> protocols) throws IOException {
        JoinGroupReply reply = JoinGroupHandler.handle(version,
                simpleRequest(version, groupId, memberId, protocols), state);
        assertTrue(reply instanceof JoinGroupReply.Answer, "expected an immediate answer");
        return ((JoinGroupReply.Answer) reply).body().toByteArray();
    }

    private JoinResp join(short version, String groupId, String memberId, List<Proto> protocols) throws IOException {
        return parse(version, answered(version, groupId, memberId, protocols));
    }

    private DelayedResponse delayed(String groupId, String memberId) {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5,
                simpleRequest((short) 5, groupId, memberId, defaultProtocols()), state);
        assertTrue(reply instanceof JoinGroupReply.Delayed, "expected a pending join");
        return ((JoinGroupReply.Delayed) reply).response();
    }

    /** v5 join in one round trip through MEMBER_ID_REQUIRED, returning the assigned member id. */
    private String establishedMember(String groupId) throws IOException {
        JoinResp required = join((short) 5, groupId, "", defaultProtocols());
        assertEquals(79, required.error());
        JoinResp joined = join((short) 5, groupId, required.memberId(), defaultProtocols());
        assertEquals(0, joined.error());
        return required.memberId();
    }

    // ---- single member -----------------------------------------------------------------

    @Test
    @DisplayName("v0: an empty member id joins directly — generation 1, leader is the joiner, members filled")
    void v0JoinsDirectly() throws IOException {
        JoinResp resp = join((short) 0, "g0", "", defaultProtocols());
        assertEquals(0, resp.error());
        assertEquals(1, resp.generationId());
        assertEquals("range", resp.protocolName());
        assertFalse(resp.memberId().isEmpty());
        assertEquals(resp.memberId(), resp.leader());
        assertEquals(1, resp.members().size());
        MemberResp member = resp.members().get(0);
        assertEquals(resp.memberId(), member.memberId());
        assertNull(member.groupInstanceId());
        assertArrayEquals("range-metadata".getBytes(StandardCharsets.UTF_8), member.metadata());
    }

    @Test
    @DisplayName("v5: KIP-394 — empty id gets MEMBER_ID_REQUIRED (79) + id, rejoin gets generation 1 and the leader flag")
    void v5MemberIdRequiredThenLeader() throws IOException {
        JoinResp required = join((short) 5, "g5", "", defaultProtocols());
        assertEquals(79, required.error());
        assertEquals(-1, required.generationId());
        assertEquals("", required.protocolName());
        assertEquals("", required.leader());
        assertFalse(required.memberId().isEmpty());
        assertEquals(0, required.members().size());

        JoinResp joined = join((short) 5, "g5", required.memberId(), defaultProtocols());
        assertEquals(0, joined.error());
        assertEquals(1, joined.generationId());
        assertEquals("range", joined.protocolName());
        assertEquals(required.memberId(), joined.memberId());
        assertEquals(required.memberId(), joined.leader());          // the leader flag
        assertEquals(1, joined.members().size());
        assertEquals(required.memberId(), joined.members().get(0).memberId());
        assertNull(joined.members().get(0).groupInstanceId());
        assertArrayEquals("range-metadata".getBytes(StandardCharsets.UTF_8),
                joined.members().get(0).metadata());
    }

    @Test
    @DisplayName("v4 also requires a known member id; v3 does not")
    void v4RequiresKnownMemberIdV3DoesNot() throws IOException {
        JoinResp v4First = join((short) 4, "g4", "", defaultProtocols());
        assertEquals(79, v4First.error());
        JoinResp v4Second = join((short) 4, "g4", v4First.memberId(), defaultProtocols());
        assertEquals(0, v4Second.error());
        assertEquals(1, v4Second.generationId());

        JoinResp v3 = join((short) 3, "g3", "", defaultProtocols());
        assertEquals(0, v3.error());
        assertEquals(1, v3.generationId());
    }

    @Test
    @DisplayName("protocol selection: the member's first offered protocol is selected and its metadata is relayed")
    void selectsFirstOfferedProtocol() throws IOException {
        List<Proto> protocols = List.of(proto("roundrobin", "rr-meta"), proto("range", "range-meta"));
        JoinResp resp = join((short) 3, "g-select", "", protocols);
        assertEquals("roundrobin", resp.protocolName());
        assertArrayEquals("rr-meta".getBytes(StandardCharsets.UTF_8), resp.members().get(0).metadata());
    }

    // ---- multi member rebalance --------------------------------------------------------

    @Test
    @DisplayName("second member joins → rebalance waits for the first; the first rejoins and both get generation 2")
    void secondMemberTriggersRebalance() throws IOException {
        String a = establishedMember("g-multi");

        JoinResp bRequired = join((short) 5, "g-multi", "", defaultProtocols());
        assertEquals(79, bRequired.error());
        DelayedResponse bWait = delayed("g-multi", bRequired.memberId());

        // The leader A rejoins: the rebalance completes and B's waiting response is released.
        JoinResp aRejoin = join((short) 5, "g-multi", a, defaultProtocols());
        assertEquals(0, aRejoin.error());
        assertEquals(2, aRejoin.generationId());
        assertEquals(a, aRejoin.leader(), "the old leader rejoined, so it stays leader");
        assertEquals(2, aRejoin.members().size(), "the leader receives the whole group's metadata");

        JoinResp bJoined = parse((short) 5, bWait.await().toByteArray());
        assertEquals(0, bJoined.error());
        assertEquals(2, bJoined.generationId());
        assertEquals(a, bJoined.leader());
        assertEquals(bRequired.memberId(), bJoined.memberId());
        assertEquals(0, bJoined.members().size(), "followers receive an empty member list");
    }

    @Test
    @DisplayName("a follower rejoin with unchanged metadata in COMPLETING_REBALANCE returns the current generation")
    void followerUnchangedRejoinIsImmediate() throws IOException {
        String a = establishedMember("g-follower");
        JoinResp bRequired = join((short) 5, "g-follower", "", defaultProtocols());
        DelayedResponse bWait = delayed("g-follower", bRequired.memberId());
        join((short) 5, "g-follower", a, defaultProtocols());
        bWait.await();

        JoinResp bAgain = join((short) 5, "g-follower", bRequired.memberId(), defaultProtocols());
        assertEquals(0, bAgain.error());
        assertEquals(2, bAgain.generationId());
        assertEquals(a, bAgain.leader());
        assertEquals(0, bAgain.members().size());
    }

    @Test
    @DisplayName("a rebalance timeout drops the member that never rejoined and completes with the one that did")
    void rebalanceTimeoutDropsUnjoinedMember() throws IOException {
        List<Proto> protocols = defaultProtocols();
        // A new group with a 60 ms rebalance timeout: A joins, B joins and waits, nobody
        // rejoins A, so B's wait expires and removes A.
        JoinGroupReply aReply = JoinGroupHandler.handle((short) 5, request((short) 5, "g-expire",
                30000, 60, "", null, PROTOCOL_TYPE, protocols), state);
        JoinResp aFirst = parse((short) 5, ((JoinGroupReply.Answer) aReply).body().toByteArray());
        assertEquals(79, aFirst.error());
        JoinResp aSecond = parse((short) 5, ((JoinGroupReply.Answer) JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-expire", 30000, 60, aFirst.memberId(), null, PROTOCOL_TYPE, protocols),
                state)).body().toByteArray());
        assertEquals(1, aSecond.generationId());

        JoinResp bFirst = join((short) 5, "g-expire", "", protocols);
        JoinGroupReply bReply = JoinGroupHandler.handle((short) 5, request((short) 5, "g-expire",
                30000, 60, bFirst.memberId(), null, PROTOCOL_TYPE, protocols), state);
        assertTrue(bReply instanceof JoinGroupReply.Delayed);
        JoinResp bJoined = parse((short) 5,
                ((JoinGroupReply.Delayed) bReply).response().await().toByteArray());
        assertEquals(0, bJoined.error());
        assertEquals(2, bJoined.generationId());
        assertEquals(bFirst.memberId(), bJoined.memberId());
        assertEquals(bFirst.memberId(), bJoined.leader(), "the only rejoined member becomes leader");
        assertEquals(1, bJoined.members().size(), "the member that never rejoined was dropped");
    }

    // ---- protocol voting ---------------------------------------------------------------

    @Test
    @DisplayName("selection votes: with no common first choice the earliest member's vote wins the tie")
    void protocolVotingTieBreaksToEarliestMember() throws IOException {
        List<Proto> aProtocols = List.of(proto("roundrobin", "a-rr"), proto("range", "a-range"));
        List<Proto> bProtocols = List.of(proto("range", "b-range"), proto("roundrobin", "b-rr"));
        JoinResp aReq = join((short) 5, "g-vote", "", aProtocols);
        join((short) 5, "g-vote", aReq.memberId(), aProtocols);
        JoinResp bReq = join((short) 5, "g-vote", "", bProtocols);
        DelayedResponse bWait = null;
        JoinGroupReply bReply = JoinGroupHandler.handle((short) 5,
                simpleRequest((short) 5, "g-vote", bReq.memberId(), bProtocols), state);
        bWait = ((JoinGroupReply.Delayed) bReply).response();
        JoinResp aRejoin = join((short) 5, "g-vote", aReq.memberId(), aProtocols);
        assertEquals("roundrobin", aRejoin.protocolName());
        assertEquals(2, aRejoin.members().size());
        // The leader receives each member's metadata for the SELECTED protocol, not its first.
        for (MemberResp member : aRejoin.members()) {
            if (member.memberId().equals(aReq.memberId())) {
                assertArrayEquals("a-rr".getBytes(StandardCharsets.UTF_8), member.metadata());
            } else {
                assertArrayEquals("b-rr".getBytes(StandardCharsets.UTF_8), member.metadata());
            }
        }
        assertNotNull(bWait);
        bWait.await();
    }

    // ---- static membership (v5) ----------------------------------------------------------

    @Test
    @DisplayName("v5 static member: group_instance_id joins in one step and is echoed in the member list")
    void v5StaticMemberJoinsInOneStep() throws IOException {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-static", 30000, 60000, "", "instance-1", PROTOCOL_TYPE,
                        defaultProtocols()), state);
        assertTrue(reply instanceof JoinGroupReply.Answer);
        JoinResp resp = parse((short) 5, ((JoinGroupReply.Answer) reply).body().toByteArray());
        assertEquals(0, resp.error());
        assertEquals(1, resp.generationId());
        assertEquals(resp.memberId(), resp.leader());
        assertEquals("instance-1", resp.members().get(0).groupInstanceId());
    }

    // ---- error shapes (pinned against 9093 probes) ---------------------------------------

    @Test
    @DisplayName("error 25 UNKNOWN_MEMBER_ID: non-empty member id for a group that does not exist, echoed")
    void unknownMemberId() throws IOException {
        JoinResp resp = join((short) 5, "g-missing", "bogus-member", defaultProtocols());
        assertEquals(25, resp.error());
        assertEquals(-1, resp.generationId());
        assertEquals("", resp.protocolName());
        assertEquals("", resp.leader());
        assertEquals("bogus-member", resp.memberId());
        assertEquals(0, resp.members().size());
    }

    @Test
    @DisplayName("error 24 INVALID_GROUP_ID: empty group id")
    void invalidGroupId() throws IOException {
        JoinResp resp = join((short) 5, "", "", defaultProtocols());
        assertEquals(24, resp.error());
        assertEquals(-1, resp.generationId());
        assertEquals(0, resp.members().size());
    }

    @Test
    @DisplayName("error 26 INVALID_SESSION_TIMEOUT: below Kafka's 6000 ms minimum")
    void invalidSessionTimeout() throws IOException {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-session", 1000, 60000, "", null, PROTOCOL_TYPE,
                        defaultProtocols()), state);
        JoinResp resp = parse((short) 5, ((JoinGroupReply.Answer) reply).body().toByteArray());
        assertEquals(26, resp.error());
        assertEquals(-1, resp.generationId());
    }

    @Test
    @DisplayName("error 23 INCONSISTENT_GROUP_PROTOCOL: different protocol type, or no protocol offered")
    void inconsistentGroupProtocol() throws IOException {
        establishedMember("g-proto");
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-proto", 30000, 60000, "", null, "connect",
                        List.of(proto("x", "y"))), state);
        JoinResp mismatch = parse((short) 5, ((JoinGroupReply.Answer) reply).body().toByteArray());
        assertEquals(23, mismatch.error());
        assertEquals("", mismatch.memberId());

        JoinResp emptyProtocols = join((short) 5, "g-empty-protocols", "", List.of());
        assertEquals(23, emptyProtocols.error());
    }

    @Test
    @DisplayName("v5 static fencing: a member id carrying another member's group_instance_id gets FENCED_INSTANCE_ID (82)")
    void fencedInstanceId() throws IOException {
        JoinGroupReply first = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-fence", 30000, 60000, "", "instance-x", PROTOCOL_TYPE,
                        defaultProtocols()), state);
        JoinResp a = parse((short) 5, ((JoinGroupReply.Answer) first).body().toByteArray());
        assertEquals(0, a.error());

        // B (static, instance-y) joins while A is in the group; the rebalance waits for A.
        JoinGroupReply bJoin = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-fence", 30000, 60000, "", "instance-y", PROTOCOL_TYPE,
                        defaultProtocols()), state);
        assertTrue(bJoin instanceof JoinGroupReply.Delayed);
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bJoin).response();
        JoinGroupReply aRejoin = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-fence", 30000, 60000, a.memberId(), "instance-x", PROTOCOL_TYPE,
                        defaultProtocols()), state);
        assertEquals(0, parse((short) 5, ((JoinGroupReply.Answer) aRejoin).body().toByteArray()).error());
        JoinResp b = parse((short) 5, bWait.await().toByteArray());
        assertEquals(0, b.error());
        assertEquals(a.memberId(), b.leader());
        assertFalse(b.memberId().equals(a.memberId()));

        // B now presents A's instance id: that identity belongs to another member id.
        JoinGroupReply fencedReply = JoinGroupHandler.handle((short) 5,
                request((short) 5, "g-fence", 30000, 60000, b.memberId(), "instance-x",
                        PROTOCOL_TYPE, defaultProtocols()), state);
        JoinResp fenced = parse((short) 5, ((JoinGroupReply.Answer) fencedReply).body().toByteArray());
        assertEquals(82, fenced.error());
    }
}
