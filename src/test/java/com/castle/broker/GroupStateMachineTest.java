package com.castle.broker;

import com.castle.protocol.ErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The consumer-group coordinator's observable state machine: each test drives one
 * transition out of EMPTY, PREPARING_REBALANCE, COMPLETING_REBALANCE, STABLE and asserts
 * the state DescribeGroups reports plus the key facts of the transition (generation,
 * leader, membership, opaque assignment bytes, error codes).
 *
 * <p>Run with: {@code mvn -q -Dtest=GroupStateMachineTest test}
 */
class GroupStateMachineTest {

    private static final long MS = 1_000_000L;
    private static final int SESSION_TIMEOUT_MS = 6_000;

    private long now = 5_000 * MS;
    private GroupCoordinator coordinator = new GroupCoordinator();

    private void advance(long ms) {
        now += ms * MS;
    }

    private GroupCoordinator.JoinRequest request(String group, String memberId, byte[] meta) {
        return new GroupCoordinator.JoinRequest(group, SESSION_TIMEOUT_MS, 10_000, memberId, null,
                "consumer", List.of(new GroupCoordinator.Protocol("range", meta)),
                true, "client", "/127.0.0.1");
    }

    private GroupCoordinator.JoinResult joinAnswer(String group, String memberId, byte[] meta) {
        GroupCoordinator.JoinOutcome outcome = coordinator.join(request(group, memberId, meta));
        assertInstanceOf(GroupCoordinator.JoinOutcome.Answer.class, outcome);
        return ((GroupCoordinator.JoinOutcome.Answer) outcome).result();
    }

    private GroupCoordinator.PendingJoin joinDelayed(String group, String memberId, byte[] meta) {
        GroupCoordinator.JoinOutcome outcome = coordinator.join(request(group, memberId, meta));
        assertInstanceOf(GroupCoordinator.JoinOutcome.Delayed.class, outcome);
        return ((GroupCoordinator.JoinOutcome.Delayed) outcome).pending();
    }

    /** The KIP-394 two-request handshake for a fresh dynamic member; returns the member id. */
    private String establish(String group, byte[] meta) {
        GroupCoordinator.JoinResult required = joinAnswer(group, "", meta);
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, required.error());
        String id = required.memberId();
        GroupCoordinator.JoinResult joined = joinAnswer(group, id, meta);
        assertEquals(ErrorCode.NONE, joined.error());
        return id;
    }

    private GroupCoordinator.SyncResult syncAnswer(String group, int generationId, String memberId,
            Map<String, byte[]> assignments) {
        GroupCoordinator.SyncOutcome outcome = coordinator.sync(new GroupCoordinator.SyncRequest(
                group, generationId, memberId, null, assignments));
        assertInstanceOf(GroupCoordinator.SyncOutcome.Answer.class, outcome);
        return ((GroupCoordinator.SyncOutcome.Answer) outcome).result();
    }

    private GroupCoordinator.PendingSync syncDelayed(String group, int generationId, String memberId) {
        GroupCoordinator.SyncOutcome outcome = coordinator.sync(new GroupCoordinator.SyncRequest(
                group, generationId, memberId, null, Map.of()));
        assertInstanceOf(GroupCoordinator.SyncOutcome.Delayed.class, outcome);
        return ((GroupCoordinator.SyncOutcome.Delayed) outcome).pending();
    }

    @Test
    @DisplayName("EMPTY → COMPLETING_REBALANCE: first join (KIP-394 handshake, generation 1, leader is the joiner)")
    void emptyToCompletingRebalanceOnFirstJoin() {
        String group = "g-sm-first-join";
        byte[] meta = new byte[]{1, 2, 3};

        GroupCoordinator.JoinResult required = joinAnswer(group, "", meta);
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, required.error());
        String memberId = required.memberId();
        assertFalse(memberId.isEmpty());

        GroupCoordinator.GroupDescription beforeJoin = coordinator.describe(group);
        assertEquals("Empty", beforeJoin.state());
        assertEquals(0, beforeJoin.members().size());

        GroupCoordinator.JoinResult joined = joinAnswer(group, memberId, meta);
        assertEquals(ErrorCode.NONE, joined.error());
        assertEquals(1, joined.generationId());
        assertEquals(memberId, joined.leaderId());
        assertEquals(memberId, joined.memberId());
        assertEquals(1, joined.members().size());

        GroupCoordinator.GroupDescription afterJoin = coordinator.describe(group);
        assertEquals("CompletingRebalance", afterJoin.state());
        assertEquals(1, afterJoin.members().size());
        assertEquals(memberId, afterJoin.members().get(0).memberId());
    }

    @Test
    @DisplayName("COMPLETING_REBALANCE → STABLE: leader's SyncGroup stores the opaque assignment")
    void completingRebalanceToStableOnLeaderSync() {
        String group = "g-sm-sync";
        byte[] meta = new byte[]{7};
        String memberId = establish(group, meta);
        assertEquals("CompletingRebalance", coordinator.describe(group).state());

        byte[] assignment = new byte[]{1, 2};
        GroupCoordinator.SyncResult synced = syncAnswer(group, 1, memberId,
                Map.of(memberId, assignment));
        assertEquals(ErrorCode.NONE, synced.error());
        assertArrayEquals(assignment, synced.assignment());

        GroupCoordinator.GroupDescription stable = coordinator.describe(group);
        assertEquals("Stable", stable.state());
        assertEquals("range", stable.protocolData());
        assertEquals(1, stable.members().size());
        assertArrayEquals(assignment, stable.members().get(0).assignment());
    }

    @Test
    @DisplayName("STABLE → PREPARING_REBALANCE: a second member joins and its join is delayed")
    void stableToPreparingRebalanceWhenSecondMemberJoins() {
        String group = "g-sm-second-join";
        String first = establish(group, new byte[]{1});
        assertEquals(ErrorCode.NONE, syncAnswer(group, 1, first, Map.of(first, new byte[]{1})).error());
        assertEquals("Stable", coordinator.describe(group).state());

        GroupCoordinator.JoinResult required = joinAnswer(group, "", new byte[]{2});
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, required.error());
        String second = required.memberId();

        GroupCoordinator.PendingJoin pending = joinDelayed(group, second, new byte[]{2});
        assertFalse(pending.isComplete(), "second member's join waits for the first to rejoin");

        GroupCoordinator.GroupDescription preparing = coordinator.describe(group);
        assertEquals("PreparingRebalance", preparing.state());
        assertEquals(2, preparing.members().size());
        for (GroupCoordinator.DescribedMember member : preparing.members()) {
            assertEquals(0, member.metadata().length, "non-stable members carry empty metadata");
            assertEquals(0, member.assignment().length, "non-stable members carry empty assignment");
        }
    }

    @Test
    @DisplayName("PREPARING_REBALANCE → COMPLETING_REBALANCE: every member rejoins (generation 2, old leader stays)")
    void preparingRebalanceToCompletingRebalanceWhenAllRejoin() {
        String group = "g-sm-rejoin";
        String first = establish(group, new byte[]{1});
        assertEquals(ErrorCode.NONE, syncAnswer(group, 1, first, Map.of(first, new byte[]{1})).error());

        GroupCoordinator.JoinResult required = joinAnswer(group, "", new byte[]{2});
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, required.error());
        String second = required.memberId();
        GroupCoordinator.PendingJoin pending = joinDelayed(group, second, new byte[]{2});
        assertFalse(pending.isComplete());
        assertEquals("PreparingRebalance", coordinator.describe(group).state());

        GroupCoordinator.JoinResult rejoin = joinAnswer(group, first, new byte[]{1});
        assertEquals(ErrorCode.NONE, rejoin.error());
        assertEquals(2, rejoin.generationId());
        assertEquals(first, rejoin.leaderId());
        assertEquals(2, rejoin.members().size(), "the leader sees every member");

        assertTrue(pending.isComplete(), "the follower's pending join is answered");
        GroupCoordinator.JoinResult follower = pending.result();
        assertEquals(ErrorCode.NONE, follower.error());
        assertEquals(2, follower.generationId());
        assertEquals(0, follower.members().size(), "followers get an empty member list");

        assertEquals("CompletingRebalance", coordinator.describe(group).state());
    }

    @Test
    @DisplayName("COMPLETING_REBALANCE → PREPARING_REBALANCE: follower's SyncGroup timeout")
    void completingRebalanceToPreparingRebalanceOnFollowerSyncTimeout() {
        String group = "g-sm-sync-timeout";
        String first = establish(group, new byte[]{1});
        assertEquals(ErrorCode.NONE, syncAnswer(group, 1, first, Map.of(first, new byte[]{1})).error());

        GroupCoordinator.JoinResult required = joinAnswer(group, "", new byte[]{2});
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, required.error());
        String second = required.memberId();
        GroupCoordinator.PendingJoin pendingJoin = joinDelayed(group, second, new byte[]{2});
        assertFalse(pendingJoin.isComplete());

        GroupCoordinator.JoinResult rejoin = joinAnswer(group, first, new byte[]{1});
        assertEquals(ErrorCode.NONE, rejoin.error());
        assertEquals(2, rejoin.generationId());
        assertEquals("CompletingRebalance", coordinator.describe(group).state());

        GroupCoordinator.PendingSync pendingSync = syncDelayed(group, 2, second);
        GroupCoordinator.SyncResult timedOut = pendingSync.timeoutResult();
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS, timedOut.error());
        assertEquals("PreparingRebalance", coordinator.describe(group).state());
    }

    @Test
    @DisplayName("STABLE → EMPTY: the last member leaves (protocol type kept, old id and generation rejected)")
    void stableToEmptyWhenLastMemberLeaves() {
        String group = "g-sm-leave";
        String memberId = establish(group, new byte[]{1});
        assertEquals(ErrorCode.NONE, syncAnswer(group, 1, memberId, Map.of(memberId, new byte[]{1})).error());
        assertEquals("Stable", coordinator.describe(group).state());

        GroupCoordinator.LeaveResult left = coordinator.leave(group,
                List.of(new GroupCoordinator.LeaveMember(memberId, null)));
        assertEquals(ErrorCode.NONE, left.error());
        assertEquals(1, left.members().size());
        assertEquals(ErrorCode.NONE, left.members().get(0).error());

        GroupCoordinator.GroupDescription empty = coordinator.describe(group);
        assertEquals("Empty", empty.state());
        assertEquals(0, empty.members().size());
        assertEquals("consumer", empty.protocolType());

        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID,
                coordinator.heartbeat(group, 1, memberId, null));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID,
                joinAnswer(group, memberId, new byte[]{1}).error());
    }

    @Test
    @DisplayName("STABLE → PREPARING_REBALANCE: an expired follower is swept on describe")
    void stableToPreparingRebalanceOnFollowerSessionExpiry() {
        coordinator = new GroupCoordinator(() -> now);
        String group = "g-sm-expiry";

        String a = establish(group, new byte[]{1});
        GroupCoordinator.JoinResult bRequired = joinAnswer(group, "", new byte[]{2});
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, bRequired.error());
        String b = bRequired.memberId();
        GroupCoordinator.PendingJoin bPending = joinDelayed(group, b, new byte[]{2});

        GroupCoordinator.JoinResult aRejoin = joinAnswer(group, a, new byte[]{1});
        assertEquals(ErrorCode.NONE, aRejoin.error());
        assertEquals(2, aRejoin.generationId());
        assertTrue(bPending.isComplete());
        assertEquals(ErrorCode.NONE, bPending.result().error());

        assertEquals(ErrorCode.NONE, syncAnswer(group, 2, a,
                Map.of(a, new byte[]{1}, b, new byte[]{2})).error());
        assertEquals(ErrorCode.NONE, syncAnswer(group, 2, b, Map.of()).error());
        assertEquals("Stable", coordinator.describe(group).state());
        assertEquals(2, coordinator.describe(group).members().size());

        advance(2_000);
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, 2, a, null));
        advance(5_000);                       // t = 7000: B's 6000 ms session has expired, A's has not

        GroupCoordinator.GroupDescription preparing = coordinator.describe(group);
        assertEquals("PreparingRebalance", preparing.state());
        assertEquals(1, preparing.members().size());
        assertEquals(a, preparing.members().get(0).memberId());
    }
}
