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
import java.util.List;
import java.util.Map;

import static com.castle.broker.GroupTestSupport.defaultProtocols;
import static com.castle.broker.GroupTestSupport.establish;
import static com.castle.broker.GroupTestSupport.join;
import static com.castle.broker.GroupTestSupport.joinReply;
import static com.castle.broker.GroupTestSupport.joinRequest;
import static com.castle.broker.GroupTestSupport.parseJoin;
import static com.castle.broker.GroupTestSupport.syncBytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * DescribeGroups v0–4 — the {@code kafka-consumer-groups.sh --describe} read path: state
 * names and their strings, protocol type/assignor, member client id/host and, while
 * STABLE, member metadata + assignment; empty metadata/assignment in every other state;
 * Dead for unknown groups; Empty for an emptied group; group_instance_id from v4;
 * authorized_operations from v3. Shapes pinned against Kafka 3.9 on 9093 (29 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=DescribeGroupsHandlerTest test}
 */
class DescribeGroupsHandlerTest {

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

    // ---- request / response codec ---------------------------------------------------------

    private static ByteBuffer describeRequest(short version, List<String> groups, boolean auth) {
        ByteWriter w = new ByteWriter();
        w.int32(groups.size());
        for (String group : groups) {
            w.string(group);
        }
        if (version >= 3) {
            w.bool(auth);
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private byte[] describe(short version, List<String> groups, boolean auth) {
        return DescribeGroupsHandler.handle(version, describeRequest(version, groups, auth), state);
    }

    private record MemberResp(String memberId, String groupInstanceId, String clientId,
                              String clientHost, byte[] metadata, byte[] assignment) {
    }

    private record GroupResp(int error, String groupId, String state, String protocolType,
                             String protocolData, List<MemberResp> members, Integer authorizedOperations) {
    }

    private static List<GroupResp> parse(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 1) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int groupCount = r.arrayCount();
        List<GroupResp> groups = new ArrayList<>(groupCount);
        for (int g = 0; g < groupCount; g++) {
            int error = r.int16();
            String groupId = r.string();
            String groupState = r.string();
            String protocolType = r.string();
            String protocolData = r.string();
            int memberCount = r.arrayCount();
            List<MemberResp> members = new ArrayList<>(memberCount);
            for (int i = 0; i < memberCount; i++) {
                String memberId = r.string();
                String instanceId = version >= 4 ? r.string() : null;
                String clientId = r.string();
                String clientHost = r.string();
                int metadataLength = r.int32();
                byte[] metadata = r.bytes(Math.max(metadataLength, 0));
                int assignmentLength = r.int32();
                byte[] assignment = r.bytes(Math.max(assignmentLength, 0));
                members.add(new MemberResp(memberId, instanceId, clientId, clientHost, metadata, assignment));
            }
            Integer authOps = version >= 3 ? r.int32() : null;
            groups.add(new GroupResp(error, groupId, groupState, protocolType, protocolData, members, authOps));
        }
        assertEquals(0, r.remaining());
        return groups;
    }

    /** Joins as a dynamic member with a real client id/host, returning the member id. */
    private String joinWithClient(String groupId, String clientId, String clientHost) {
        GroupTestSupport.JoinResp required = parseJoin((short) 5, joinAnswer(groupId, "", clientId, clientHost));
        assertEquals(79, required.error());
        GroupTestSupport.JoinResp joined = parseJoin((short) 5,
                joinAnswer(groupId, required.memberId(), clientId, clientHost));
        assertEquals(0, joined.error());
        return joined.memberId();
    }

    private byte[] joinAnswer(String groupId, String memberId, String clientId, String clientHost) {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5, joinRequest((short) 5, groupId,
                30000, 10000, memberId, null, "consumer", defaultProtocols()), state, clientId, clientHost);
        assertInstanceOf(JoinGroupReply.Answer.class, reply);
        return GroupTestSupport.body(((JoinGroupReply.Answer) reply).body());
    }

    // ---- tests ---------------------------------------------------------------------------

    @Test
    @DisplayName("STABLE: state, protocol type/assignor, member client id/host, metadata and assignment for v0–4")
    void stableGroupAcrossVersions() {
        String member = joinWithClient("g-desc", "consumer-1", "/127.0.0.1");
        syncBytes(state, "g-desc", 1, member, Map.of(member, "assign-blob".getBytes(StandardCharsets.UTF_8)));

        for (short version = 0; version <= 4; version++) {
            byte[] body = describe(version, List.of("g-desc"), true);
            List<GroupResp> groups = parse(version, body);
            assertEquals(1, groups.size(), "v" + version);
            GroupResp group = groups.get(0);
            assertEquals(0, group.error(), "v" + version);
            assertEquals("g-desc", group.groupId());
            assertEquals("Stable", group.state());
            assertEquals("consumer", group.protocolType());
            assertEquals("range", group.protocolData(), "the selected assignor");
            assertEquals(1, group.members().size());
            MemberResp m = group.members().get(0);
            assertEquals(member, m.memberId());
            assertNull(m.groupInstanceId(), "v" + version + " group_instance_id is null for a dynamic member");
            assertEquals("consumer-1", m.clientId(), "from the JoinGroup request header");
            assertEquals("/127.0.0.1", m.clientHost());
            assertArrayEquals("range-meta".getBytes(StandardCharsets.UTF_8), m.metadata());
            assertArrayEquals("assign-blob".getBytes(StandardCharsets.UTF_8), m.assignment());
            if (version >= 3) {
                assertEquals(Integer.MIN_VALUE, group.authorizedOperations(),
                        "no ACLs: INT32_MIN, the not-requested/unknown convention");
            } else {
                assertNull(group.authorizedOperations());
            }
        }
    }

    @Test
    @DisplayName("COMPLETING_REBALANCE and PREPARING_REBALANCE: no protocol_data, empty metadata/assignment")
    void nonStableStatesHaveNoAssignment() {
        String a = joinWithClient("g-desc-2", "consumer-a", "/127.0.0.1");
        // After the join, before SyncGroup: COMPLETING_REBALANCE.
        GroupResp completing = parse((short) 4, describe((short) 4, List.of("g-desc-2"), false)).get(0);
        assertEquals("CompletingRebalance", completing.state());
        assertEquals("", completing.protocolData());
        assertEquals("consumer", completing.protocolType());
        assertEquals(1, completing.members().size());
        assertEquals("consumer-a", completing.members().get(0).clientId());
        assertEquals(0, completing.members().get(0).metadata().length);
        assertEquals(0, completing.members().get(0).assignment().length);
        assertEquals(Integer.MIN_VALUE, completing.authorizedOperations());

        syncBytes(state, "g-desc-2", 1, a, Map.of(a, new byte[]{1}));

        // A second member triggers PREPARING_REBALANCE and waits.
        GroupTestSupport.JoinResp bRequired = join(state, (short) 5, "g-desc-2", "",
                defaultProtocols());
        JoinGroupReply bReply = joinReply(state, (short) 5, joinRequest((short) 5, "g-desc-2",
                30000, 10000, bRequired.memberId(), null, "consumer", defaultProtocols()));
        assertInstanceOf(JoinGroupReply.Delayed.class, bReply);
        GroupResp preparing = parse((short) 4, describe((short) 4, List.of("g-desc-2"), false)).get(0);
        assertEquals("PreparingRebalance", preparing.state());
        assertEquals("", preparing.protocolData());
        assertEquals(2, preparing.members().size());
        for (MemberResp m : preparing.members()) {
            assertEquals(0, m.metadata().length, "non-stable describes carry no metadata");
            assertEquals(0, m.assignment().length, "non-stable describes carry no assignment");
        }
    }

    @Test
    @DisplayName("unknown group → error 0, state Dead, empty strings/members; an emptied group → Empty with protocol type kept")
    void deadAndEmptyGroups() {
        GroupResp unknown = parse((short) 4, describe((short) 4, List.of("never-seen"), true)).get(0);
        assertEquals(0, unknown.error());
        assertEquals("never-seen", unknown.groupId());
        assertEquals("Dead", unknown.state());
        assertEquals("", unknown.protocolType());
        assertEquals("", unknown.protocolData());
        assertEquals(0, unknown.members().size());
        assertEquals(Integer.MIN_VALUE, unknown.authorizedOperations());

        GroupResp emptyId = parse((short) 4, describe((short) 4, List.of(""), true)).get(0);
        assertEquals(0, emptyId.error());
        assertEquals("", emptyId.groupId());
        assertEquals("Dead", emptyId.state());

        String member = establish(state, "g-desc-empty");
        syncBytes(state, "g-desc-empty", 1, member, Map.of(member, new byte[]{1}));
        GroupTestSupport.leave(state, (short) 3, "g-desc-empty",
                List.of(new GroupTestSupport.LeaveMemberInput(member, null)));
        GroupResp emptied = parse((short) 4, describe((short) 4, List.of("g-desc-empty"), false)).get(0);
        assertEquals("Empty", emptied.state());
        assertEquals("consumer", emptied.protocolType(), "Kafka keeps protocol_type when the last member leaves");
        assertEquals("", emptied.protocolData());
        assertEquals(0, emptied.members().size());
    }

    @Test
    @DisplayName("static member: group_instance_id appears from v4 only; null before")
    void staticMemberInstanceIdFromV4() {
        GroupTestSupport.JoinResp required = joinReplyStatic("g-desc-static", "inst-a");
        assertEquals(0, required.error());
        syncBytes(state, "g-desc-static", 1, required.memberId(),
                Map.of(required.memberId(), new byte[]{7}));

        GroupResp v3 = parse((short) 3, describe((short) 3, List.of("g-desc-static"), false)).get(0);
        assertNull(v3.members().get(0).groupInstanceId());
        GroupResp v4 = parse((short) 4, describe((short) 4, List.of("g-desc-static"), false)).get(0);
        assertEquals("inst-a", v4.members().get(0).groupInstanceId());
        assertEquals("Stable", v4.state());
    }

    private GroupTestSupport.JoinResp joinReplyStatic(String groupId, String instanceId) {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5, joinRequest((short) 5, groupId,
                30000, 10000, "", instanceId, "consumer", defaultProtocols()), state);
        assertInstanceOf(JoinGroupReply.Answer.class, reply);
        return parseJoin((short) 5, GroupTestSupport.body(((JoinGroupReply.Answer) reply).body()));
    }

    @Test
    @DisplayName("multiple group ids answer in request order; include_authorized_operations does not change the INT32_MIN convention")
    void multipleGroupsInOrder() {
        String member = establish(state, "g-desc-first");
        syncBytes(state, "g-desc-first", 1, member, Map.of(member, new byte[]{1}));
        List<GroupResp> groups = parse((short) 4, describe((short) 4,
                List.of("g-desc-first", "missing-group"), true));
        assertEquals(2, groups.size());
        assertEquals("g-desc-first", groups.get(0).groupId());
        assertEquals("Stable", groups.get(0).state());
        assertEquals("missing-group", groups.get(1).groupId());
        assertEquals("Dead", groups.get(1).state());

        List<GroupResp> withoutAuth = parse((short) 4, describe((short) 4,
                List.of("g-desc-first"), false));
        assertEquals(Integer.MIN_VALUE, withoutAuth.get(0).authorizedOperations());
    }

    @Test
    @DisplayName("malformed groups count (< -1) answers INVALID_REQUEST (42) instead of crashing the connection")
    void malformedCountAnswers42() {
        ByteWriter w = new ByteWriter();
        w.int32(-7);
        byte[] body = DescribeGroupsHandler.handle((short) 4, ByteBuffer.wrap(w.toByteArray()), state);
        List<GroupResp> groups = parse((short) 4, body);
        assertEquals(1, groups.size());
        assertEquals(42, groups.get(0).error());
        assertEquals(0, groups.get(0).members().size());
    }
}
