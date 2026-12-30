package com.castle.broker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.castle.broker.GroupTestSupport.LeaveMemberInput;
import static com.castle.broker.GroupTestSupport.LeaveResp;
import static com.castle.broker.GroupTestSupport.defaultProtocols;
import static com.castle.broker.GroupTestSupport.establish;
import static com.castle.broker.GroupTestSupport.heartbeat;
import static com.castle.broker.GroupTestSupport.join;
import static com.castle.broker.GroupTestSupport.joinReply;
import static com.castle.broker.GroupTestSupport.leave;
import static com.castle.broker.GroupTestSupport.leaveBytes;
import static com.castle.broker.GroupTestSupport.parseJoin;
import static com.castle.broker.GroupTestSupport.syncBytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * LeaveGroup v0–3: the batch identity form of v3 vs the single member_id of v0–2, the
 * error flattening for old versions (members[0].error becomes the top-level code),
 * per-member errors inside a 0 top-level for v3, static removal by group_instance_id,
 * pending KIP-394 members, and the group transition a leave triggers. Shapes pinned
 * against Kafka 3.9 on 9093 (29 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=LeaveGroupHandlerTest test}
 */
class LeaveGroupHandlerTest {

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

    private GroupTestSupport.JoinResp staticJoin(String groupId, String memberId, String instanceId) {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5, GroupTestSupport.joinRequest(
                (short) 5, groupId, 30000, 10000, memberId, instanceId, "consumer",
                defaultProtocols()), state);
        return parseJoin((short) 5, GroupTestSupport.body(((JoinGroupReply.Answer) reply).body()));
    }

    @Test
    @DisplayName("v3: a member leaves → 0 top-level + members[0] error 0; the group empties, protocol type stays")
    void v3SingleMemberLeaves() {
        String a = establish(state, "g-leave-v3");
        syncBytes(state, "g-leave-v3", 1, a, Map.of(a, new byte[]{1}));

        LeaveResp resp = leave(state, (short) 3, "g-leave-v3", List.of(new LeaveMemberInput(a, null)));
        assertEquals(0, resp.error());
        assertEquals(1, resp.members().size());
        assertEquals(a, resp.members().get(0).memberId());
        assertEquals(null, resp.members().get(0).groupInstanceId());
        assertEquals(0, resp.members().get(0).error());

        GroupCoordinator.GroupDescription described = state.groups().describe("g-leave-v3");
        assertEquals("Empty", described.state());
        assertEquals("consumer", described.protocolType(), "Kafka keeps protocol_type on an empty group");
        assertEquals(0, described.members().size());

        // LeaveGroup emptied the group into generation 2; the next join completes into 3.
        GroupTestSupport.JoinResp required = join(state, (short) 5, "g-leave-v3", "",
                defaultProtocols());
        assertEquals(79, required.error());
        GroupTestSupport.JoinResp joined = join(state, (short) 5, "g-leave-v3",
                required.memberId(), defaultProtocols());
        assertEquals(0, joined.error());
        assertEquals(3, joined.generationId());
    }

    @Test
    @DisplayName("v0–2: single member form — success 0, unknown member flattened to top-level 25, unknown group 25")
    void oldVersionsFlattenTheSingleMemberError() {
        for (short version = 0; version <= 2; version++) {
            String group = "g-leave-old-" + version;
            String a = establish(state, group);
            syncBytes(state, group, 1, a, Map.of(a, new byte[]{1}));

            byte[] okBytes = leaveBytes(state, version, group,
                    List.of(new LeaveMemberInput(a, null)));
            LeaveResp ok = GroupTestSupport.parseLeave(version, okBytes);
            assertEquals(0, ok.error(), "v" + version + " leave success");
            assertEquals(0, ok.members().size(), "v0–2 have no members array");
            assertEquals(version >= 1 ? 6 : 2, okBytes.length, "throttle enters at v1");

            LeaveResp again = leave(state, version, group,
                    List.of(new LeaveMemberInput(a, null)));
            assertEquals(25, again.error(), "v" + version + " unknown member flattens to top level");

            LeaveResp missing = leave(state, version, "no-such-" + group,
                    List.of(new LeaveMemberInput(a, null)));
            assertEquals(25, missing.error(), "v" + version + " unknown group");
        }
    }

    @Test
    @DisplayName("v3: unknown member and unknown group are member-level 25 inside a 0 top level; empty group id is 24")
    void v3ErrorShapes() {
        String a = establish(state, "g-leave-shapes");
        syncBytes(state, "g-leave-shapes", 1, a, Map.of(a, new byte[]{1}));

        LeaveResp ghost = leave(state, (short) 3, "g-leave-shapes",
                List.of(new LeaveMemberInput("ghost", null)));
        assertEquals(0, ghost.error());
        assertEquals(1, ghost.members().size());
        assertEquals("ghost", ghost.members().get(0).memberId());
        assertEquals(25, ghost.members().get(0).error());

        LeaveResp noGroup = leave(state, (short) 3, "no-such-group",
                List.of(new LeaveMemberInput("ghost", null)));
        assertEquals(0, noGroup.error());
        assertEquals(25, noGroup.members().get(0).error());

        LeaveResp emptyGroup = leave(state, (short) 3, "",
                List.of(new LeaveMemberInput("ghost", null)));
        assertEquals(24, emptyGroup.error());
        assertEquals(0, emptyGroup.members().size());
    }

    @Test
    @DisplayName("leaving one of two STABLE members starts a rebalance; the survivor rejoins and takes the group")
    void leavingStartsRebalanceForSurvivor() {
        String a = establish(state, "g-leave-two");
        syncBytes(state, "g-leave-two", 1, a, Map.of(a, new byte[]{1}));

        GroupTestSupport.JoinResp bRequired = join(state, (short) 5, "g-leave-two", "",
                defaultProtocols());
        JoinGroupReply bReply = joinReply(state, (short) 5, GroupTestSupport.joinRequest(
                (short) 5, "g-leave-two", 30000, 10000, bRequired.memberId(), null, "consumer",
                defaultProtocols()));
        assertInstanceOf(JoinGroupReply.Delayed.class, bReply);
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bReply).response();
        assertEquals(0, join(state, (short) 5, "g-leave-two", a, defaultProtocols()).error());
        GroupTestSupport.JoinResp bJoined = parseJoin((short) 5, GroupTestSupport.body(bWait.await()));
        syncBytes(state, "g-leave-two", 2, a,
                Map.of(a, new byte[]{1, 1}, bJoined.memberId(), new byte[]{2, 2}));

        LeaveResp left = leave(state, (short) 3, "g-leave-two",
                List.of(new LeaveMemberInput(bJoined.memberId(), null)));
        assertEquals(0, left.error());
        assertEquals(0, left.members().get(0).error());

        GroupCoordinator.GroupDescription described = state.groups().describe("g-leave-two");
        assertEquals("PreparingRebalance", described.state());
        assertEquals(1, described.members().size());
        assertEquals(a, described.members().get(0).memberId());

        // The survivor's next heartbeat says "rejoin", and its rejoin bumps the generation.
        assertEquals(27, heartbeat(state, (short) 3, "g-leave-two", 2, a, null));
        GroupTestSupport.JoinResp aRejoin = join(state, (short) 5, "g-leave-two", a,
                defaultProtocols());
        assertEquals(0, aRejoin.error());
        assertEquals(3, aRejoin.generationId());
        assertEquals(a, aRejoin.leader());
        assertEquals(1, aRejoin.members().size(), "the member that left is gone");
        syncBytes(state, "g-leave-two", 3, a, Map.of(a, new byte[]{9}));
        GroupCoordinator.GroupDescription stable = state.groups().describe("g-leave-two");
        assertEquals("Stable", stable.state());
        assertEquals(1, stable.members().size());
        assertEquals(1, stable.members().get(0).assignment().length);
        assertEquals(9, stable.members().get(0).assignment()[0]);
    }

    @Test
    @DisplayName("a KIP-394 pending member id can leave the group (error 0) and is no longer joinable")
    void pendingMemberIdCanLeave() {
        GroupTestSupport.JoinResp required = join(state, (short) 5, "g-leave-pending", "",
                defaultProtocols());
        assertEquals(79, required.error());

        LeaveResp left = leave(state, (short) 3, "g-leave-pending",
                List.of(new LeaveMemberInput(required.memberId(), null)));
        assertEquals(0, left.error());
        assertEquals(0, left.members().get(0).error());
        assertEquals(required.memberId(), left.members().get(0).memberId());

        GroupTestSupport.JoinResp rejoin = join(state, (short) 5, "g-leave-pending",
                required.memberId(), defaultProtocols());
        assertEquals(25, rejoin.error());
    }

    @Test
    @DisplayName("v3 batch form removes several members in one request; the last one empties the group")
    void v3BatchRemovesBothMembers() {
        String a = establish(state, "g-leave-batch");
        syncBytes(state, "g-leave-batch", 1, a, Map.of(a, new byte[]{1}));
        GroupTestSupport.JoinResp bRequired = join(state, (short) 5, "g-leave-batch", "",
                defaultProtocols());
        JoinGroupReply bReply = joinReply(state, (short) 5, GroupTestSupport.joinRequest(
                (short) 5, "g-leave-batch", 30000, 10000, bRequired.memberId(), null, "consumer",
                defaultProtocols()));
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bReply).response();
        join(state, (short) 5, "g-leave-batch", a, defaultProtocols());
        GroupTestSupport.JoinResp bJoined = parseJoin((short) 5, GroupTestSupport.body(bWait.await()));
        syncBytes(state, "g-leave-batch", 2, a,
                Map.of(a, new byte[]{1}, bJoined.memberId(), new byte[]{2}));

        LeaveResp left = leave(state, (short) 3, "g-leave-batch", List.of(
                new LeaveMemberInput(bJoined.memberId(), null),
                new LeaveMemberInput(a, null)));
        assertEquals(0, left.error());
        assertEquals(2, left.members().size());
        assertEquals(0, left.members().get(0).error());
        assertEquals(0, left.members().get(1).error());
        GroupCoordinator.GroupDescription described = state.groups().describe("g-leave-batch");
        assertEquals("Empty", described.state());
        assertEquals(0, described.members().size());
    }

    @Test
    @DisplayName("static membership: removal by group_instance_id with empty member id; fenced cross-instance; unknown instance")
    void staticRemovalByInstanceIdAndFencing() {
        GroupTestSupport.JoinResp aFirst = staticJoin("g-leave-static", "", "inst-a");
        assertEquals(0, aFirst.error());
        syncBytes(state, "g-leave-static", 1, aFirst.memberId(),
                Map.of(aFirst.memberId(), new byte[]{1}));

        // Second static member triggers a rebalance; inst-a rejoins to complete generation 2.
        JoinGroupReply bReply = joinReply(state, (short) 5, GroupTestSupport.joinRequest(
                (short) 5, "g-leave-static", 30000, 10000, "", "inst-b", "consumer",
                defaultProtocols()));
        DelayedResponse bWait = ((JoinGroupReply.Delayed) bReply).response();
        GroupTestSupport.JoinResp aRejoin = staticJoin("g-leave-static", aFirst.memberId(), "inst-a");
        assertEquals(2, aRejoin.generationId());
        GroupTestSupport.JoinResp bJoined = parseJoin((short) 5, GroupTestSupport.body(bWait.await()));
        syncBytes(state, "g-leave-static", 2, aRejoin.memberId(),
                Map.of(aRejoin.memberId(), new byte[]{1}, bJoined.memberId(), new byte[]{2}));

        // Member A presenting B's instance id is fenced (82); an unmapped instance is unknown (25).
        LeaveResp fenced = leave(state, (short) 3, "g-leave-static",
                List.of(new LeaveMemberInput(aRejoin.memberId(), "inst-b")));
        assertEquals(0, fenced.error());
        assertEquals(82, fenced.members().get(0).error());
        assertEquals("inst-b", fenced.members().get(0).groupInstanceId());

        LeaveResp unknownInstance = leave(state, (short) 3, "g-leave-static",
                List.of(new LeaveMemberInput(aRejoin.memberId(), "inst-nope")));
        assertEquals(25, unknownInstance.members().get(0).error());

        // Administrative removal: empty member id + group_instance_id.
        LeaveResp byInstance = leave(state, (short) 3, "g-leave-static",
                List.of(new LeaveMemberInput("", "inst-b")));
        assertEquals(0, byInstance.error());
        assertEquals("", byInstance.members().get(0).memberId());
        assertEquals("inst-b", byInstance.members().get(0).groupInstanceId());
        assertEquals(0, byInstance.members().get(0).error());
        GroupCoordinator.GroupDescription afterRemoval = state.groups().describe("g-leave-static");
        assertEquals(1, afterRemoval.members().size());
        assertEquals(aRejoin.memberId(), afterRemoval.members().get(0).memberId());
        assertEquals("PreparingRebalance", afterRemoval.state());
    }
}
