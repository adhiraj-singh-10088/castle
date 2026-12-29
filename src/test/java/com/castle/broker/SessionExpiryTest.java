package com.castle.broker;

import com.castle.protocol.ErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Session expiry without a background timer: the coordinator sweeps expired members at
 * the head of every call, driven here by a fake nanosecond clock. Covers a member
 * surviving past its original deadline because heartbeats refresh it, a dead follower
 * being removed on the survivor's heartbeat, a dead leader handing over, expiry in the
 * middle of a PREPARING_REBALANCE completing with the rejoined survivor, and the last
 * member expiring into an empty group.
 *
 * <p>Run with: {@code mvn -q -Dtest=SessionExpiryTest test}
 */
class SessionExpiryTest {

    private static final long MS = 1_000_000L;

    private long now = 5_000 * MS;
    private final GroupCoordinator coordinator = new GroupCoordinator(() -> now);

    private void advance(long ms) {
        now += ms * MS;
    }

    private GroupCoordinator.JoinRequest request(String group, String memberId, int sessionTimeoutMs,
            String meta) {
        return new GroupCoordinator.JoinRequest(group, sessionTimeoutMs, 10_000, memberId, null,
                "consumer",
                List.of(new GroupCoordinator.Protocol("range", meta.getBytes(StandardCharsets.UTF_8))),
                true, "client", "/127.0.0.1");
    }

    private GroupCoordinator.JoinResult join(String group, String memberId, int sessionTimeoutMs,
            String meta) {
        GroupCoordinator.JoinOutcome outcome = coordinator.join(
                request(group, memberId, sessionTimeoutMs, meta));
        assertInstanceOf(GroupCoordinator.JoinOutcome.Answer.class, outcome);
        return ((GroupCoordinator.JoinOutcome.Answer) outcome).result();
    }

    private GroupCoordinator.PendingJoin joinDelayed(String group, String memberId,
            int sessionTimeoutMs, String meta) {
        GroupCoordinator.JoinOutcome outcome = coordinator.join(
                request(group, memberId, sessionTimeoutMs, meta));
        assertInstanceOf(GroupCoordinator.JoinOutcome.Delayed.class, outcome);
        return ((GroupCoordinator.JoinOutcome.Delayed) outcome).pending();
    }

    private String establish(String group, int sessionTimeoutMs, String meta) {
        GroupCoordinator.JoinResult required = join(group, "", sessionTimeoutMs, meta);
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, required.error());
        String id = required.memberId();
        GroupCoordinator.JoinResult joined = join(group, id, sessionTimeoutMs, meta);
        assertEquals(ErrorCode.NONE, joined.error());
        return id;
    }

    private void sync(String group, int generationId, String memberId, Map<String, byte[]> assignments) {
        GroupCoordinator.SyncOutcome outcome = coordinator.sync(new GroupCoordinator.SyncRequest(
                group, generationId, memberId, null, assignments));
        assertInstanceOf(GroupCoordinator.SyncOutcome.Answer.class, outcome);
        assertEquals(ErrorCode.NONE, ((GroupCoordinator.SyncOutcome.Answer) outcome).result().error());
    }

    /** Two dynamic members A (leader) and B (follower), STABLE in generation 2. */
    private String[] twoMembersStable(String group, int sessionA, int sessionB) {
        String a = establish(group, sessionA, "meta-a");
        GroupCoordinator.JoinResult bRequired = join(group, "", sessionB, "meta-b");
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, bRequired.error());
        String b = bRequired.memberId();
        GroupCoordinator.PendingJoin bPending = joinDelayed(group, b, sessionB, "meta-b");

        GroupCoordinator.JoinResult aRejoin = join(group, a, sessionA, "meta-a");
        assertEquals(ErrorCode.NONE, aRejoin.error());
        assertEquals(2, aRejoin.generationId());
        assertEquals(a, aRejoin.leaderId());
        assertTrue(bPending.isComplete());
        GroupCoordinator.JoinResult bJoined = bPending.result();
        assertEquals(ErrorCode.NONE, bJoined.error());
        assertEquals(2, bJoined.generationId());
        assertEquals(a, bJoined.leaderId());
        assertEquals(0, bJoined.members().size(), "followers get no member list");

        Map<String, byte[]> assignments = new LinkedHashMap<>();
        assignments.put(a, new byte[]{1, 1});
        assignments.put(b, new byte[]{2, 2});
        sync(group, 2, a, assignments);
        sync(group, 2, b, Map.of());
        GroupCoordinator.GroupDescription stable = coordinator.describe(group);
        assertEquals("Stable", stable.state());
        assertEquals(2, stable.members().size());
        return new String[]{a, b};
    }

    @Test
    @DisplayName("heartbeats refresh the deadline: a member survives past its original session timeout")
    void heartbeatKeepsMemberAlivePastItsOriginalDeadline() {
        String group = "g-survive";
        String a = establish(group, 6000, "meta");
        sync(group, 1, a, Map.of(a, new byte[]{1}));

        advance(5000);
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, 1, a, null));
        advance(5000);                       // t = 10000, past the original 6000 ms deadline
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, 1, a, null));
        GroupCoordinator.GroupDescription alive = coordinator.describe(group);
        assertEquals("Stable", alive.state());
        assertEquals(1, alive.members().size());

        advance(4000);                       // t = 14000, still inside the refreshed 6000 ms
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, 1, a, null));
        assertEquals("Stable", coordinator.describe(group).state());
    }

    @Test
    @DisplayName("a follower that stops heartbeating is swept on the survivor's heartbeat; survivor rejoins and owns everything")
    void expiredFollowerIsRemovedOnSurvivorsHeartbeat() {
        String group = "g-expire-follower";
        String[] members = twoMembersStable(group, 6000, 6000);
        String a = members[0];
        String b = members[1];
        int generation = 2;

        advance(2000);
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, generation, a, null));
        advance(2000);
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, generation, a, null));
        // t = 4000: B's deadline is still 6000. Now t = 7000 — B has missed its session.
        advance(3000);
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS,
                coordinator.heartbeat(group, generation, a, null));

        GroupCoordinator.GroupDescription preparing = coordinator.describe(group);
        assertEquals("PreparingRebalance", preparing.state());
        assertEquals(1, preparing.members().size());
        assertEquals(a, preparing.members().get(0).memberId());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, coordinator.heartbeat(group, generation, b, null));

        GroupCoordinator.JoinResult aRejoin = join(group, a, 6000, "meta-a");
        assertEquals(ErrorCode.NONE, aRejoin.error());
        assertEquals(3, aRejoin.generationId());
        assertEquals(a, aRejoin.leaderId());
        assertEquals(1, aRejoin.members().size(), "the expired member is gone from the group");
        sync(group, 3, a, Map.of(a, new byte[]{9, 9}));
        GroupCoordinator.GroupDescription stable = coordinator.describe(group);
        assertEquals("Stable", stable.state());
        assertEquals(1, stable.members().size());
        assertEquals(2, stable.members().get(0).assignment().length);
    }

    @Test
    @DisplayName("when the leader expires the survivor's heartbeat says rejoin and the survivor becomes leader")
    void expiredLeaderHandsOverToSurvivor() {
        String group = "g-expire-leader";
        String[] members = twoMembersStable(group, 6000, 6000);
        String a = members[0];
        String b = members[1];
        int generation = 2;

        advance(2000);
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, generation, b, null));
        advance(3000);
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(group, generation, b, null));
        advance(2500);                     // t = 7500: A's 6000 ms session has expired, B's has not
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS,
                coordinator.heartbeat(group, generation, b, null));

        GroupCoordinator.JoinResult bRejoin = join(group, b, 6000, "meta-b");
        assertEquals(ErrorCode.NONE, bRejoin.error());
        assertEquals(3, bRejoin.generationId());
        assertEquals(b, bRejoin.leaderId(), "the old leader expired, so the rejoined follower leads");
        assertEquals(1, bRejoin.members().size());
        assertEquals(b, bRejoin.members().get(0).memberId());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, coordinator.heartbeat(group, generation, a, null));
    }

    @Test
    @DisplayName("a member expiring during PREPARING_REBALANCE completes the rebalance with the one that rejoined")
    void expiryDuringPreparingRebalanceCompletesWithRejoinedMember() {
        String group = "g-expire-preparing";
        // A has a short session, B a long one, so B outlives A after both synced.
        String[] members = twoMembersStable(group, 6000, 30000);
        String a = members[0];
        String b = members[1];

        // B rejoins with changed metadata: a rebalance starts and B's join waits for A.
        GroupCoordinator.PendingJoin bWaiting = joinDelayed(group, b, 30000, "meta-b2");
        assertEquals("PreparingRebalance", coordinator.describe(group).state());

        advance(7000);                     // past A's 6000 ms deadline; B has 30000 ms
        GroupCoordinator.GroupDescription describing = coordinator.describe(group);
        assertEquals("CompletingRebalance", describing.state(), "expiry completed the rebalance");
        assertTrue(bWaiting.isComplete(), "the waiting join was answered by the expiry sweep");
        GroupCoordinator.JoinResult bJoined = bWaiting.result();
        assertEquals(ErrorCode.NONE, bJoined.error());
        assertEquals(3, bJoined.generationId());
        assertEquals(b, bJoined.leaderId());
        assertEquals(1, bJoined.members().size());
        assertEquals(b, bJoined.members().get(0).memberId());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, coordinator.heartbeat(group, 2, a, null));
    }

    @Test
    @DisplayName("the last member expiring empties the group; its old member id and generation are rejected")
    void lastMemberExpiryEmptiesGroup() {
        String group = "g-expire-last";
        String a = establish(group, 6000, "meta");
        sync(group, 1, a, Map.of(a, new byte[]{1}));

        advance(7000);
        GroupCoordinator.GroupDescription emptied = coordinator.describe(group);
        assertEquals("Empty", emptied.state());
        assertEquals("consumer", emptied.protocolType(), "protocol type survives into Empty, as in Kafka");
        assertEquals(0, emptied.members().size());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, coordinator.heartbeat(group, 1, a, null));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, join(group, a, 6000, "meta").error());
    }
}
