package com.castle.broker;

import com.castle.protocol.ErrorCode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.LongSupplier;

/**
 * The consumer-group coordinator: the membership state machine behind FindCoordinator,
 * JoinGroup, SyncGroup, Heartbeat, LeaveGroup and DescribeGroups (Week 5).
 *
 * <p>The broker does not assign partitions. It runs Kafka's classic group protocol:
 * a group moves EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE, gaining a
 * generation on every completed rebalance. The client-side leader computes the
 * assignment from the subscriptions in the members' JoinGroup metadata; the broker
 * relays its assignment blob unchanged through SyncGroup ("assignment is opaque
 * bytes"). All group state is in memory — the durable offsets log arrives in Week 6.
 *
 * <p><b>JoinGroup.</b> A new dynamic member (v4+, no static identity) is first told
 * MEMBER_ID_REQUIRED (79) with a generated member id, then rejoins with that id —
 * KIP-394's two-request handshake. A rebalance completes when every current member has
 * rejoined; until then the JoinGroup calls stay pending as delayed responses on the
 * connection threads, bounded by the rebalance timeout (a timed-out rebalance drops
 * the members that never re-joined). The returned {@link JoinOutcome.Delayed} is
 * attached to a {@link DelayedResponse} by the handler; the coordinator resolves the
 * waiter with a {@link JoinResult} and calls {@code tryComplete()} when the state
 * machine reaches COMPLETING_REBALANCE.
 *
 * <p><b>SyncGroup.</b> In COMPLETING_REBALANCE the leader sends every member's
 * assignment; the coordinator stores them (missing members get an empty blob), moves
 * the group to STABLE and answers all waiting followers. A follower's SyncGroup that
 * arrives before the leader's waits the same way. The assignment bytes are stored and
 * returned byte-for-byte — castle never decodes them.
 *
 * <p><b>Heartbeat, LeaveGroup and session expiry.</b> Every member carries a session
 * deadline refreshed by a successful Heartbeat (in any non-empty state), a JoinGroup
 * and a completed SyncGroup. A Heartbeat answers NONE in STABLE and
 * COMPLETING_REBALANCE, REBALANCE_IN_PROGRESS in PREPARING_REBALANCE, and the
 * validation errors 24/25/22/82 in Kafka's order (member before generation). There is
 * no background purger thread: every public coordinator call first sweeps members whose
 * deadline passed ({@link #expireExpiredMembers()}) — a real Kafka timer fires when
 * nobody calls, but every survivor's heartbeat keeps calling here, and the sweep is
 * deterministic under the test clock. Removing a member (expired or LeaveGroup) drops
 * its pending waiters, transitions a STABLE/COMPLETING group to PREPARING_REBALANCE,
 * and completes a rebalance that just became fully joined; the last member leaving
 * empties the group. LeaveGroup removes by member id, by static group.instance.id
 * (empty member id), and removes KIP-394 pending ids.
 *
 * <p><b>DescribeGroups.</b> Reads the same in-memory state back out: group state name
 * (Stable/CompletingRebalance/PreparingRebalance/Empty, or Dead for an unknown group),
 * protocol type and selected assignor, and for each member its client id/host and — in
 * STABLE — the subscription metadata and assignment blob. Non-stable states carry
 * empty metadata/assignment, as Kafka does.
 *
 * <p><b>OffsetCommit validation (Week 6).</b> {@link #validateOffsetCommit} answers
 * whether a commit is allowed for a group's current state and membership, in Kafka's
 * order: a group that does not exist accepts a simple commit (generation &lt; 0) and is
 * registered as Empty; a member commit checks the member (25/82) before the generation
 * (22); an Empty group accepts a simple commit; a non-empty group rejects a simple
 * commit (25); COMPLETING_REBALANCE answers 27; STABLE and PREPARING_REBALANCE accept
 * and refresh the member's session deadline. The offsets themselves are stored by
 * {@link OffsetStore}; this class only decides whether the commit may happen.
 *
 * <p><b>Scope cuts.</b> One broker, so every group key resolves to this node (and
 * transaction coordinator lookups get NOT_COORDINATOR, matching InitProducerId).
 */
public final class GroupCoordinator {

    /** Kafka's defaults for group.min/max.session.timeout.ms — castle has no separate config yet. */
    public static final int MIN_SESSION_TIMEOUT_MS = 6_000;
    public static final int MAX_SESSION_TIMEOUT_MS = 1_800_000;

    private enum State { EMPTY, PREPARING_REBALANCE, COMPLETING_REBALANCE, STABLE }

    /** One protocol a member offers: the assignor name and its opaque subscription metadata. */
    public record Protocol(String name, byte[] metadata) {
    }

    /** A parsed JoinGroup request; version-only fields arrive already defaulted by the handler. */
    public record JoinRequest(String groupId, int sessionTimeoutMs, int rebalanceTimeoutMs,
                              String memberId, String groupInstanceId, String protocolType,
                              List<Protocol> protocols, boolean requireKnownMemberId,
                              String clientId, String clientHost) {
    }

    /** The parsed SyncGroup request: the leader's assignment map (member id → opaque bytes). */
    public record SyncRequest(String groupId, int generationId, String memberId,
                              String groupInstanceId, Map<String, byte[]> assignments) {
    }

    /** One identity named in a LeaveGroup request (v3+); v0–2 carries the single member id. */
    public record LeaveMember(String memberId, String groupInstanceId) {
    }

    /** One member's answer inside a LeaveGroup response. */
    public record LeaveMemberResult(String memberId, String groupInstanceId, ErrorCode error) {
    }

    /** The LeaveGroup response data: a top-level error and one result per leaving identity. */
    public record LeaveResult(ErrorCode error, List<LeaveMemberResult> members) {
        public static LeaveResult error(ErrorCode error) {
            return new LeaveResult(error, List.of());
        }
    }

    /** One member as DescribeGroups reports it. Metadata/assignment are empty unless STABLE. */
    public record DescribedMember(String memberId, String groupInstanceId, String clientId,
                                  String clientHost, byte[] metadata, byte[] assignment) {
    }

    /** One group as DescribeGroups reports it; an unknown group is the "Dead" state. */
    public record GroupDescription(ErrorCode error, String groupId, String state,
                                   String protocolType, String protocolData,
                                   List<DescribedMember> members) {

        public static GroupDescription dead(String groupId) {
            return new GroupDescription(ErrorCode.NONE, groupId == null ? "" : groupId, "Dead",
                    "", "", List.of());
        }
    }

    /** One member as the leader sees it in a JoinGroup response. */
    public record JoinMember(String memberId, String groupInstanceId, byte[] metadata) {
    }

    /** The response data for one member's JoinGroup. */
    public record JoinResult(ErrorCode error, int generationId, String protocolName,
                             String leaderId, String memberId, List<JoinMember> members) {
        public static JoinResult error(String memberId, ErrorCode error) {
            return new JoinResult(error, -1, "", "", memberId == null ? "" : memberId, List.of());
        }
    }

    /** The response data for one member's SyncGroup. */
    public record SyncResult(ErrorCode error, byte[] assignment) {
        public static SyncResult error(ErrorCode error) {
            return new SyncResult(error, new byte[0]);
        }
    }

    /** What JoinGroup produced: an answer now, or a wait until the rebalance completes. */
    public sealed interface JoinOutcome {
        record Answer(JoinResult result) implements JoinOutcome {
        }

        record Delayed(PendingJoin pending) implements JoinOutcome {
        }
    }

    /** What SyncGroup produced: an answer now, or a follower waiting for the leader's assignment. */
    public sealed interface SyncOutcome {
        record Answer(SyncResult result) implements SyncOutcome {
        }

        record Delayed(PendingSync pending) implements SyncOutcome {
        }
    }

    private static final byte[] EMPTY = new byte[0];

    private final Map<String, Group> groups = new HashMap<>();
    /** Nanosecond clock for session deadlines; overridable so expiry is deterministic in tests. */
    private final LongSupplier nowNanos;

    public GroupCoordinator() {
        this(System::nanoTime);
    }

    /** Test seam: drive deadlines off a fake clock instead of System.nanoTime. */
    public GroupCoordinator(LongSupplier nowNanos) {
        this.nowNanos = nowNanos;
    }

    // ---- JoinGroup -------------------------------------------------------------------

    /**
     * Runs the JoinGroup state machine for one request. Returns an answer when the
     * group is ready (single-member joins are immediate) or a pending waiter when
     * other members still have to rejoin.
     */
    public synchronized JoinOutcome join(JoinRequest request) {
        expireExpiredMembers();
        String groupId = request.groupId();
        if (groupId == null || groupId.isEmpty()) {
            return new JoinOutcome.Answer(JoinResult.error(request.memberId(), ErrorCode.INVALID_GROUP_ID));
        }
        if (request.sessionTimeoutMs() < MIN_SESSION_TIMEOUT_MS
                || request.sessionTimeoutMs() > MAX_SESSION_TIMEOUT_MS) {
            return new JoinOutcome.Answer(JoinResult.error(request.memberId(), ErrorCode.INVALID_SESSION_TIMEOUT));
        }

        String memberId = request.memberId() == null ? "" : request.memberId();
        boolean unknownMember = memberId.isEmpty();
        Group group = groups.get(groupId);
        if (group == null) {
            if (!unknownMember) {
                // A non-empty member id names a member no group has ever seen.
                return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID));
            }
            group = new Group(groupId);
            groups.put(groupId, group);
        }
        if (!group.supportsProtocols(request)) {
            return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.INCONSISTENT_GROUP_PROTOCOL));
        }

        String instanceId = request.groupInstanceId();
        if (unknownMember) {
            if (instanceId != null) {
                // Static membership (v5): the identity is the group.instance.id, and Kafka
                // does not require a known member id first. A fresh identity replaces a
                // previous member with the same instance id.
                String previous = group.staticMemberId(instanceId);
                if (previous != null) {
                    group.members.remove(previous);
                }
                return addNewMember(group, request, newMemberId());
            }
            if (request.requireKnownMemberId()) {
                String fresh = newMemberId();
                group.pendingMemberIds.add(fresh);
                return new JoinOutcome.Answer(JoinResult.error(fresh, ErrorCode.MEMBER_ID_REQUIRED));
            }
            return addNewMember(group, request, newMemberId());
        }

        if (group.pendingMemberIds.remove(memberId)) {
            // KIP-394's second request: the pending member id just became a real member.
            return addNewMember(group, request, memberId);
        }
        Member member = group.members.get(memberId);
        if (member == null) {
            if (instanceId != null) {
                String mapped = group.staticMemberId(instanceId);
                if (mapped != null && !mapped.equals(memberId)) {
                    return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.FENCED_INSTANCE_ID));
                }
            }
            return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID));
        }
        if (instanceId != null) {
            String mapped = group.staticMemberId(instanceId);
            if (mapped == null) {
                return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID));
            }
            if (!mapped.equals(memberId)) {
                return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.FENCED_INSTANCE_ID));
            }
        }
        return rejoinExisting(group, member, request);
    }

    private JoinOutcome addNewMember(Group group, JoinRequest request, String memberId) {
        Member member = new Member(memberId, request.groupInstanceId());
        member.update(request);
        refreshHeartbeat(member);
        if (group.members.isEmpty()) {
            group.protocolType = request.protocolType();
        }
        group.members.put(memberId, member);
        switch (group.state) {
            case EMPTY, STABLE, COMPLETING_REBALANCE -> startRebalance(group, memberId);
            case PREPARING_REBALANCE -> {
                member.awaitingJoin = true;
                group.rebalanceTimeoutMs = Math.max(group.rebalanceTimeoutMs, member.rebalanceTimeoutMs);
            }
        }
        return completeOrWait(group, memberId);
    }

    private JoinOutcome rejoinExisting(Group group, Member member, JoinRequest request) {
        String memberId = request.memberId();
        refreshHeartbeat(member);
        switch (group.state) {
            case EMPTY -> {
                return new JoinOutcome.Answer(JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID));
            }
            case PREPARING_REBALANCE -> {
                member.update(request);
                member.awaitingJoin = true;
                group.rebalanceTimeoutMs = Math.max(group.rebalanceTimeoutMs, member.rebalanceTimeoutMs);
                return completeOrWait(group, memberId);
            }
            case COMPLETING_REBALANCE -> {
                if (matches(member, request.protocols())) {
                    // Same metadata: the member missed the join response, not a rebalance.
                    return new JoinOutcome.Answer(resultFor(group, memberId));
                }
                member.update(request);
                startRebalance(group, memberId);
                return completeOrWait(group, memberId);
            }
            case STABLE -> {
                boolean leader = memberId.equals(group.leaderId);
                if (leader || !matches(member, request.protocols())) {
                    // The leader rejoining (to pick up topic metadata changes) or a
                    // metadata change forces a new generation, as in Kafka.
                    member.update(request);
                    startRebalance(group, memberId);
                    return completeOrWait(group, memberId);
                }
                return new JoinOutcome.Answer(resultFor(group, memberId));
            }
        }
        throw new IllegalStateException("unreachable group state");
    }

    /** Moves a group to PREPARING_REBALANCE: every member has to rejoin; one just did. */
    private void startRebalance(Group group, String joinedMemberId) {
        if (group.state == State.COMPLETING_REBALANCE) {
            failPendingSyncs(group, ErrorCode.REBALANCE_IN_PROGRESS);
        }
        group.state = State.PREPARING_REBALANCE;
        group.rebalanceTimeoutMs = 0;
        for (Member member : group.members.values()) {
            member.awaitingJoin = false;
            member.assignment = EMPTY;
            group.rebalanceTimeoutMs = Math.max(group.rebalanceTimeoutMs, member.rebalanceTimeoutMs);
        }
        Member joined = joinedMemberId == null ? null : group.members.get(joinedMemberId);
        if (joined != null) {
            joined.awaitingJoin = true;
        }
    }

    private JoinOutcome completeOrWait(Group group, String memberId) {
        if (allMembersJoined(group)) {
            group.pendingJoins.remove(memberId);
            completeRebalance(group);
            return new JoinOutcome.Answer(resultFor(group, memberId));
        }
        PendingJoin pending = new PendingJoin(group.groupId, memberId, group.rebalanceTimeoutMs);
        group.pendingJoins.put(memberId, pending);
        return new JoinOutcome.Delayed(pending);
    }

    private static boolean allMembersJoined(Group group) {
        if (group.members.isEmpty()) {
            return false;
        }
        for (Member member : group.members.values()) {
            if (!member.awaitingJoin) {
                return false;
            }
        }
        return true;
    }

    /**
     * Completes the rebalance: picks the protocol all members can run (Kafka's
     * vote-by-preference rule), bumps the generation, elects the leader (the old
     * leader if it rejoined, else the first rejoined member), and resolves every
     * pending JoinGroup with its response data.
     */
    private void completeRebalance(Group group) {
        List<Member> joined = new ArrayList<>();
        for (Member member : group.members.values()) {
            if (member.awaitingJoin) {
                joined.add(member);
            }
        }
        if (joined.isEmpty()) {
            return;
        }
        String selected = selectProtocol(group);
        group.generationId++;
        group.protocolName = selected;
        String oldLeader = group.leaderId;
        Member oldLeaderMember = oldLeader == null ? null : group.members.get(oldLeader);
        group.leaderId = oldLeaderMember != null && oldLeaderMember.awaitingJoin
                ? oldLeader : joined.get(0).memberId;
        group.state = State.COMPLETING_REBALANCE;
        for (Member member : group.members.values()) {
            member.awaitingJoin = false;
            member.assignment = EMPTY;
        }
        resolvePendingJoins(group);
        for (Member member : group.members.values()) {
            refreshHeartbeat(member);
        }
    }

    private void resolvePendingJoins(Group group) {
        List<PendingJoin> waiters = new ArrayList<>(group.pendingJoins.values());
        group.pendingJoins.clear();
        for (PendingJoin pending : waiters) {
            Member member = group.members.get(pending.memberId);
            pending.result = member == null || group.state == State.EMPTY
                    ? JoinResult.error(pending.memberId, ErrorCode.UNKNOWN_MEMBER_ID)
                    : resultFor(group, pending.memberId);
        }
        // tryComplete outside the field writes: the response future completes once,
        // and anything it runs re-enters this monitor safely (reentrant synchronized).
        for (PendingJoin pending : waiters) {
            pending.signal();
        }
    }

    /**
     * The JoinGroup response for one member in the current generation: the leader gets
     * every member's metadata for the selected protocol; followers get an empty list.
     */
    private JoinResult resultFor(Group group, String memberId) {
        Member member = group.members.get(memberId);
        if (member == null) {
            return JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID);
        }
        List<JoinMember> members = List.of();
        if (memberId.equals(group.leaderId)) {
            List<JoinMember> all = new ArrayList<>(group.members.size());
            for (Member peer : group.members.values()) {
                byte[] metadata = peer.protocols.getOrDefault(group.protocolName, EMPTY);
                all.add(new JoinMember(peer.memberId, peer.groupInstanceId, metadata));
            }
            members = all;
        }
        return new JoinResult(ErrorCode.NONE, group.generationId,
                group.protocolName == null ? "" : group.protocolName,
                group.leaderId == null ? "" : group.leaderId,
                memberId, members);
    }

    /**
     * Kafka's protocol selection: pick from the names every member supports. Each
     * member votes for its most preferred common protocol, and the protocol with the
     * most votes wins (ties go to the earliest encountered vote — members are
     * iterated in join order).
     */
    private static String selectProtocol(Group group) {
        Set<String> candidates = new LinkedHashSet<>();
        boolean first = true;
        for (Member member : group.members.values()) {
            if (first) {
                candidates.addAll(member.protocols.keySet());
                first = false;
            } else {
                candidates.retainAll(member.protocols.keySet());
            }
        }
        if (candidates.isEmpty()) {
            // Only reachable if a member's metadata changed without the supports check
            // catching it; fall back to the first member's first protocol.
            return group.members.values().iterator().next().protocols.keySet().iterator().next();
        }
        Map<String, Integer> votes = new LinkedHashMap<>();
        for (Member member : group.members.values()) {
            for (String name : member.protocols.keySet()) {
                if (candidates.contains(name)) {
                    votes.merge(name, 1, Integer::sum);
                    break;
                }
            }
        }
        String winner = null;
        int best = -1;
        for (Map.Entry<String, Integer> vote : votes.entrySet()) {
            if (vote.getValue() > best) {
                best = vote.getValue();
                winner = vote.getKey();
            }
        }
        return winner == null ? candidates.iterator().next() : winner;
    }

    /** The rebalance timeout passed: drop members that never rejoined, then finish. */
    private void expireJoin(Group group) {
        if (group == null || group.state != State.PREPARING_REBALANCE) {
            return;
        }
        List<Member> stale = new ArrayList<>();
        for (Member member : group.members.values()) {
            if (!member.awaitingJoin) {
                stale.add(member);
            }
        }
        for (Member member : stale) {
            group.members.remove(member.memberId);
        }
        if (group.members.isEmpty()) {
            becomeEmpty(group);
            return;
        }
        completeRebalance(group);
    }

    // ---- SyncGroup -------------------------------------------------------------------

    /** Runs the SyncGroup state machine; the leader's assignment map is stored opaquely. */
    public synchronized SyncOutcome sync(SyncRequest request) {
        expireExpiredMembers();
        String groupId = request.groupId();
        if (groupId == null || groupId.isEmpty()) {
            return new SyncOutcome.Answer(SyncResult.error(ErrorCode.INVALID_GROUP_ID));
        }
        Group group = groups.get(groupId);
        if (group == null) {
            return new SyncOutcome.Answer(SyncResult.error(ErrorCode.UNKNOWN_MEMBER_ID));
        }
        Member member = group.members.get(request.memberId());
        if (member == null) {
            return new SyncOutcome.Answer(SyncResult.error(ErrorCode.UNKNOWN_MEMBER_ID));
        }
        if (request.groupInstanceId() != null) {
            String mapped = group.staticMemberId(request.groupInstanceId());
            if (mapped == null) {
                return new SyncOutcome.Answer(SyncResult.error(ErrorCode.UNKNOWN_MEMBER_ID));
            }
            if (!mapped.equals(request.memberId())) {
                return new SyncOutcome.Answer(SyncResult.error(ErrorCode.FENCED_INSTANCE_ID));
            }
        }
        if (request.generationId() != group.generationId) {
            return new SyncOutcome.Answer(SyncResult.error(ErrorCode.ILLEGAL_GENERATION));
        }
        switch (group.state) {
            case EMPTY -> {
                return new SyncOutcome.Answer(SyncResult.error(ErrorCode.UNKNOWN_MEMBER_ID));
            }
            case PREPARING_REBALANCE -> {
                return new SyncOutcome.Answer(SyncResult.error(ErrorCode.REBALANCE_IN_PROGRESS));
            }
            case STABLE -> {
                refreshHeartbeat(member);
                return new SyncOutcome.Answer(new SyncResult(ErrorCode.NONE, member.assignment));
            }
            case COMPLETING_REBALANCE -> {
                if (member.memberId.equals(group.leaderId)) {
                    for (Member peer : group.members.values()) {
                        byte[] assigned = request.assignments().get(peer.memberId);
                        peer.assignment = assigned == null ? EMPTY : assigned;
                    }
                    group.state = State.STABLE;
                    group.pendingSyncs.remove(member.memberId);
                    resolvePendingSyncs(group);
                    for (Member peer : group.members.values()) {
                        refreshHeartbeat(peer);
                    }
                    return new SyncOutcome.Answer(new SyncResult(ErrorCode.NONE, member.assignment));
                }
                PendingSync pending = new PendingSync(group.groupId, member.memberId,
                        group.generationId, group.rebalanceTimeoutMs);
                group.pendingSyncs.put(member.memberId, pending);
                return new SyncOutcome.Delayed(pending);
            }
        }
        throw new IllegalStateException("unreachable group state");
    }

    private void resolvePendingSyncs(Group group) {
        List<PendingSync> waiters = new ArrayList<>(group.pendingSyncs.values());
        group.pendingSyncs.clear();
        for (PendingSync pending : waiters) {
            Member member = group.members.get(pending.memberId);
            pending.result = member == null
                    ? SyncResult.error(ErrorCode.UNKNOWN_MEMBER_ID)
                    : new SyncResult(ErrorCode.NONE, member.assignment);
        }
        for (PendingSync pending : waiters) {
            pending.signal();
        }
    }

    private void failPendingSyncs(Group group, ErrorCode error) {
        List<PendingSync> waiters = new ArrayList<>(group.pendingSyncs.values());
        group.pendingSyncs.clear();
        for (PendingSync pending : waiters) {
            pending.result = SyncResult.error(error);
        }
        for (PendingSync pending : waiters) {
            pending.signal();
        }
    }

    /**
     * A follower's SyncGroup timed out waiting for the leader: the group goes back to
     * PREPARING_REBALANCE and every waiting follower is told to rejoin (Kafka's
     * onExpirePendingSync). No member is removed here — session expiry owns that.
     */
    private void expireSync(Group group) {
        failPendingSyncs(group, ErrorCode.REBALANCE_IN_PROGRESS);
        group.state = State.PREPARING_REBALANCE;
        for (Member member : group.members.values()) {
            member.awaitingJoin = false;
            member.assignment = EMPTY;
        }
    }

    // ---- Heartbeat -------------------------------------------------------------------

    /**
     * One Heartbeat: validate member and generation in Kafka's order (member before
     * generation, static fencing before both), then answer by state — NONE in STABLE
     * and COMPLETING_REBALANCE (consumers may heartbeat between JoinGroup and
     * SyncGroup), REBALANCE_IN_PROGRESS in PREPARING_REBALANCE. Every accepted
     * heartbeat refreshes the member's session deadline (pinned on 9093, 29 Dec). A
     * member expired by the sweep is unknown here, which tells the client to rejoin.
     */
    public synchronized ErrorCode heartbeat(String groupId, int generationId, String memberId,
            String groupInstanceId) {
        expireExpiredMembers();
        if (groupId == null || groupId.isEmpty()) {
            return ErrorCode.INVALID_GROUP_ID;
        }
        Group group = groups.get(groupId);
        if (group == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        Member member = group.members.get(memberId);
        if (groupInstanceId != null) {
            String mapped = group.staticMemberId(groupInstanceId);
            if (mapped == null) {
                return ErrorCode.UNKNOWN_MEMBER_ID;
            }
            if (!mapped.equals(memberId)) {
                return ErrorCode.FENCED_INSTANCE_ID;
            }
        }
        if (member == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        if (generationId != group.generationId) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        switch (group.state) {
            case EMPTY -> {
                return ErrorCode.UNKNOWN_MEMBER_ID;
            }
            case COMPLETING_REBALANCE -> {
                refreshHeartbeat(member);
                return ErrorCode.NONE;
            }
            case PREPARING_REBALANCE -> {
                refreshHeartbeat(member);
                return ErrorCode.REBALANCE_IN_PROGRESS;
            }
            case STABLE -> {
                refreshHeartbeat(member);
                return ErrorCode.NONE;
            }
        }
        throw new IllegalStateException("unreachable group state");
    }

    // ---- LeaveGroup ------------------------------------------------------------------

    /**
     * Removes the named members. Each result is per identity: an unknown member is a
     * member-level error inside a 0 top-level (v0–2 flattens that one error to the
     * top level in the handler, as Kafka's response constructor does). Identity forms:
     * a member id; a static group.instance.id with an empty member id (administrative
     * removal); or a KIP-394 pending member id. Removing the last member empties the
     * group; removing a member from STABLE/COMPLETING starts a rebalance so the
     * survivors pick up the released partitions. Shapes pinned on 9093 (29 Dec).
     */
    public synchronized LeaveResult leave(String groupId, List<LeaveMember> leaving) {
        expireExpiredMembers();
        if (groupId == null || groupId.isEmpty()) {
            return LeaveResult.error(ErrorCode.INVALID_GROUP_ID);
        }
        Group group = groups.get(groupId);
        List<LeaveMemberResult> results = new ArrayList<>(leaving.size());
        if (group == null) {
            for (LeaveMember member : leaving) {
                results.add(new LeaveMemberResult(nullToEmpty(member.memberId()), member.groupInstanceId(),
                        ErrorCode.UNKNOWN_MEMBER_ID));
            }
            return new LeaveResult(ErrorCode.NONE, results);
        }
        for (LeaveMember leavingMember : leaving) {
            String memberId = nullToEmpty(leavingMember.memberId());
            String instanceId = leavingMember.groupInstanceId();
            ErrorCode error;
            if (memberId.isEmpty() && instanceId != null) {
                String mapped = group.staticMemberId(instanceId);
                if (mapped == null) {
                    error = ErrorCode.UNKNOWN_MEMBER_ID;
                } else {
                    removeMember(group, mapped);
                    error = ErrorCode.NONE;
                }
            } else if (group.pendingMemberIds.remove(memberId)) {
                error = ErrorCode.NONE;
                if (group.state == State.PREPARING_REBALANCE && allMembersJoined(group)) {
                    completeRebalance(group);
                }
            } else {
                String mapped = instanceId == null ? null : group.staticMemberId(instanceId);
                if (instanceId != null && mapped == null) {
                    error = ErrorCode.UNKNOWN_MEMBER_ID;
                } else if (instanceId != null && !mapped.equals(memberId)) {
                    error = ErrorCode.FENCED_INSTANCE_ID;
                } else if (!group.members.containsKey(memberId)) {
                    error = ErrorCode.UNKNOWN_MEMBER_ID;
                } else {
                    removeMember(group, memberId);
                    error = ErrorCode.NONE;
                }
            }
            results.add(new LeaveMemberResult(memberId, instanceId, error));
        }
        return new LeaveResult(ErrorCode.NONE, results);
    }

    // ---- OffsetCommit validation (Week 6) --------------------------------------------

    /**
     * Kafka's {@code validateOffsetCommit} + the state gate of {@code doCommitOffsets}:
     * may this OffsetCommit be stored? Pure validation plus two Kafka side effects — a
     * simple commit (generation &lt; 0, no member identity) on an unknown group registers
     * the group as Empty, and an accepted commit in STABLE or PREPARING_REBALANCE
     * refreshes the member's session deadline.
     *
     * <p>Semantics pinned on reference Kafka 3.9 (9093, 30 Dec): empty group ids are
     * legal for the offset APIs (no INVALID_GROUP_ID); an unknown group accepts a
     * generation &lt; 0 commit (22 otherwise); a known Empty group accepts it; a known
     * non-empty group rejects a simple commit with 25; a member commit validates the
     * static instance mapping and member id (25/82) BEFORE the generation (22);
     * COMPLETING_REBALANCE answers 27 REBALANCE_IN_PROGRESS; commits are still accepted
     * during PREPARING_REBALANCE (the consumer learns of the rebalance from the next
     * heartbeat, as Kafka's comment says).
     */
    public synchronized ErrorCode validateOffsetCommit(String groupId, int generationId,
            String memberId, String groupInstanceId) {
        expireExpiredMembers();
        String gid = nullToEmpty(groupId);
        String mid = nullToEmpty(memberId);
        Group group = groups.get(gid);
        if (group == null) {
            if (generationId < 0) {
                // The group is not relying on Kafka for group management: allow the commit
                // and register the group as Empty, as Kafka's addGroup(new GroupMetadata(...,
                // Empty, ...)) does — describe/list then see a group with offsets.
                groups.put(gid, new Group(gid));
                return ErrorCode.NONE;
            }
            return ErrorCode.ILLEGAL_GENERATION;
        }
        if (generationId < 0 && group.state == State.EMPTY) {
            return ErrorCode.NONE;
        }
        if (generationId >= 0 || !mid.isEmpty() || groupInstanceId != null) {
            ErrorCode memberError = validateCurrentMember(group, mid, groupInstanceId);
            if (memberError != ErrorCode.NONE) {
                return memberError;
            }
            if (generationId != group.generationId) {
                return ErrorCode.ILLEGAL_GENERATION;
            }
        } else if (group.state != State.EMPTY) {
            // When the group is non-empty only members may commit offsets.
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        if (group.state == State.COMPLETING_REBALANCE) {
            return ErrorCode.REBALANCE_IN_PROGRESS;
        }
        if (group.state == State.STABLE || group.state == State.PREPARING_REBALANCE) {
            Member member = group.members.get(mid);
            if (member != null) {
                refreshHeartbeat(member);
            }
        }
        return ErrorCode.NONE;
    }

    /** Kafka's validateCurrentMember: static instance mapping first, then the member id. */
    private static ErrorCode validateCurrentMember(Group group, String memberId, String groupInstanceId) {
        if (groupInstanceId != null) {
            String current = group.staticMemberId(groupInstanceId);
            if (current == null) {
                return ErrorCode.UNKNOWN_MEMBER_ID;
            }
            return current.equals(memberId) ? ErrorCode.NONE : ErrorCode.FENCED_INSTANCE_ID;
        }
        return group.members.containsKey(memberId) ? ErrorCode.NONE : ErrorCode.UNKNOWN_MEMBER_ID;
    }

    // ---- DescribeGroups ----------------------------------------------------------------

    /**
     * The group state as DescribeGroups reports it: state name, protocol type and
     * selected assignor, and each member's client id/host. In STABLE the member's
     * subscription metadata and stored assignment; in every other state Kafka sends
     * empty bytes for both (member.describeNoMetadata). An unknown group is "Dead".
     */
    public synchronized GroupDescription describe(String groupId) {
        expireExpiredMembers();
        if (groupId == null || groupId.isEmpty()) {
            return GroupDescription.dead(groupId);
        }
        Group group = groups.get(groupId);
        if (group == null) {
            return GroupDescription.dead(groupId);
        }
        boolean stable = group.state == State.STABLE;
        String protocolType = group.protocolType == null ? "" : group.protocolType;
        String protocolData = stable && group.protocolName != null ? group.protocolName : "";
        List<DescribedMember> members = new ArrayList<>(group.members.size());
        for (Member member : group.members.values()) {
            byte[] metadata = EMPTY;
            byte[] assignment = EMPTY;
            if (stable) {
                metadata = member.protocols.getOrDefault(group.protocolName, EMPTY);
                assignment = member.assignment;
            }
            members.add(new DescribedMember(member.memberId, member.groupInstanceId,
                    member.clientId, member.clientHost, metadata, assignment));
        }
        return new GroupDescription(ErrorCode.NONE, group.groupId, stateName(group.state),
                protocolType, protocolData, members);
    }

    // ---- session expiry ----------------------------------------------------------------

    /**
     * Removes every member whose session deadline has passed, across all groups.
     *
     * <p>Kafka schedules a heartbeat-expiration timer per member. Castle instead
     * sweeps at the head of every public coordinator call: the surviving members keep
     * heartbeating, so an expired peer is removed on the next request any of them
     * makes (and an explicit describe/leave/join also sees the removal). The sweep is
     * a pure function of the injected clock, which makes expiry deterministic in tests.
     */
    private void expireExpiredMembers() {
        if (groups.isEmpty()) {
            return;
        }
        long now = nowNanos.getAsLong();
        for (Group group : new ArrayList<>(groups.values())) {
            for (Member member : new ArrayList<>(group.members.values())) {
                if (now - member.heartbeatDeadlineNanos >= 0) {
                    removeMember(group, member.memberId);
                }
            }
        }
    }

    private void refreshHeartbeat(Member member) {
        member.heartbeatDeadlineNanos = nowNanos.getAsLong() + member.sessionTimeoutMs * 1_000_000L;
    }

    /**
     * Kafka's removeMemberAndUpdateGroup: resolve the removed member's own pending
     * Join/Sync waiters with UNKNOWN_MEMBER_ID, remove it, then move the group —
     * an empty group becomes EMPTY; a STABLE or COMPLETING group starts a rebalance
     * (survivors must rejoin, pending syncs get 27); a PREPARING group whose remaining
     * members have all rejoined completes now.
     */
    private void removeMember(Group group, String memberId) {
        Member member = group.members.remove(memberId);
        if (member == null) {
            return;
        }
        PendingJoin pendingJoin = group.pendingJoins.remove(memberId);
        if (pendingJoin != null) {
            pendingJoin.result = JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID);
            pendingJoin.signal();
        }
        PendingSync pendingSync = group.pendingSyncs.remove(memberId);
        if (pendingSync != null) {
            pendingSync.result = SyncResult.error(ErrorCode.UNKNOWN_MEMBER_ID);
            pendingSync.signal();
        }
        if (group.members.isEmpty()) {
            becomeEmpty(group);
            return;
        }
        switch (group.state) {
            case EMPTY -> {
                // No members by definition; nothing to rebalance.
            }
            case STABLE, COMPLETING_REBALANCE -> startRebalance(group, null);
            case PREPARING_REBALANCE -> {
                if (allMembersJoined(group)) {
                    completeRebalance(group);
                }
            }
        }
    }

    /**
     * A group with no members left: bump the generation, clear leader and selected
     * protocol, and stay Empty. protocolType is kept — Kafka retains it on an empty
     * group (describe of an emptied group still shows it; pinned on 9093).
     */
    private void becomeEmpty(Group group) {
        group.generationId++;
        group.state = State.EMPTY;
        group.protocolName = null;
        group.leaderId = null;
        group.rebalanceTimeoutMs = 0;
        group.pendingMemberIds.clear();
        resolvePendingJoins(group);
        failPendingSyncs(group, ErrorCode.UNKNOWN_MEMBER_ID);
    }

    private static String stateName(State state) {
        return switch (state) {
            case EMPTY -> "Empty";
            case PREPARING_REBALANCE -> "PreparingRebalance";
            case COMPLETING_REBALANCE -> "CompletingRebalance";
            case STABLE -> "Stable";
        };
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    // ---- helpers ---------------------------------------------------------------------

    private static String newMemberId() {
        return "member-" + UUID.randomUUID();
    }

    private static boolean matches(Member member, List<Protocol> protocols) {
        if (member.protocols.size() != protocols.size()) {
            return false;
        }
        var iterator = member.protocols.entrySet().iterator();
        for (Protocol protocol : protocols) {
            Map.Entry<String, byte[]> stored = iterator.next();
            if (!stored.getKey().equals(protocol.name())
                    || !Arrays.equals(stored.getValue(), protocol.metadata())) {
                return false;
            }
        }
        return true;
    }

    /** The group-side state: membership, generation, protocol, and the delayed waiters. */
    private static final class Group {

        final String groupId;
        State state = State.EMPTY;
        int generationId;
        String protocolType;
        String protocolName;
        String leaderId;
        int rebalanceTimeoutMs;
        final LinkedHashMap<String, Member> members = new LinkedHashMap<>();
        final Set<String> pendingMemberIds = new HashSet<>();
        final Map<String, PendingJoin> pendingJoins = new LinkedHashMap<>();
        final Map<String, PendingSync> pendingSyncs = new LinkedHashMap<>();

        Group(String groupId) {
            this.groupId = groupId;
        }

        /** Kafka's GroupMetadata.supportsProtocols: empty group needs a real type/list; a non-empty group needs the same type and a protocol every member supports. */
        boolean supportsProtocols(JoinRequest request) {
            boolean hasType = request.protocolType() != null && !request.protocolType().isEmpty();
            if (members.isEmpty()) {
                return hasType && !request.protocols().isEmpty();
            }
            if (!hasType || !request.protocolType().equals(protocolType) || request.protocols().isEmpty()) {
                return false;
            }
            for (Protocol protocol : request.protocols()) {
                boolean supportedByAll = true;
                for (Member member : members.values()) {
                    if (!member.protocols.containsKey(protocol.name())) {
                        supportedByAll = false;
                        break;
                    }
                }
                if (supportedByAll) {
                    return true;
                }
            }
            return false;
        }

        String staticMemberId(String instanceId) {
            for (Member member : members.values()) {
                if (instanceId.equals(member.groupInstanceId)) {
                    return member.memberId;
                }
            }
            return null;
        }
    }

    /** One group member: identity, offered protocols, and per-rebalance flags. */
    private static final class Member {

        final String memberId;
        final String groupInstanceId;
        final LinkedHashMap<String, byte[]> protocols = new LinkedHashMap<>();
        String protocolType;
        int sessionTimeoutMs;
        int rebalanceTimeoutMs;
        String clientId = "";
        String clientHost = "";
        boolean awaitingJoin;
        byte[] assignment = EMPTY;
        /** Wall-clock-independent (nanoTime) instant the member's session expires. */
        long heartbeatDeadlineNanos;

        Member(String memberId, String groupInstanceId) {
            this.memberId = memberId;
            this.groupInstanceId = groupInstanceId;
        }

        void update(JoinRequest request) {
            protocols.clear();
            for (Protocol protocol : request.protocols()) {
                protocols.put(protocol.name(), protocol.metadata());
            }
            protocolType = request.protocolType();
            sessionTimeoutMs = request.sessionTimeoutMs();
            rebalanceTimeoutMs = request.rebalanceTimeoutMs();
            clientId = request.clientId() == null ? "" : request.clientId();
            clientHost = request.clientHost() == null ? "" : request.clientHost();
        }
    }

    /** A JoinGroup connection thread waiting for the rest of the group to rejoin. */
    public final class PendingJoin {

        private final String groupId;
        private final String memberId;
        private final long rebalanceTimeoutMs;
        private JoinResult result;
        private volatile DelayedResponse response;

        private PendingJoin(String groupId, String memberId, long rebalanceTimeoutMs) {
            this.groupId = groupId;
            this.memberId = memberId;
            this.rebalanceTimeoutMs = rebalanceTimeoutMs;
        }

        /** The bound the handler puts on the delayed response: the group's rebalance timeout. */
        public long timeoutMs() {
            return rebalanceTimeoutMs;
        }

        /** The waiter's condition — true once the rebalance (or a timeout) resolved this member. */
        public boolean isComplete() {
            synchronized (GroupCoordinator.this) {
                return result != null;
            }
        }

        /** The resolved response data; only valid when {@link #isComplete()}. */
        public JoinResult result() {
            synchronized (GroupCoordinator.this) {
                return result;
            }
        }

        /**
         * Called by the connection thread when the delayed response deadline passes:
         * expire the rebalance if this waiter was not resolved yet, then answer.
         */
        public JoinResult timeoutResult() {
            synchronized (GroupCoordinator.this) {
                if (result == null) {
                    expireJoin(groups.get(groupId));
                    if (result == null) {
                        Group group = groups.get(groupId);
                        Member member = group == null ? null : group.members.get(memberId);
                        result = member == null || group.state == State.EMPTY
                                ? JoinResult.error(memberId, ErrorCode.UNKNOWN_MEMBER_ID)
                                : resultFor(group, memberId);
                    }
                }
                return result;
            }
        }

        /** The handler registers its DelayedResponse so a completion can wake this waiter. */
        public void attach(DelayedResponse delayed) {
            synchronized (GroupCoordinator.this) {
                this.response = delayed;
            }
            if (isComplete()) {
                delayed.tryComplete();
            }
        }

        private void signal() {
            DelayedResponse current = response;
            if (current != null) {
                current.tryComplete();
            }
        }
    }

    /** A follower's SyncGroup connection thread waiting for the leader's assignment. */
    public final class PendingSync {

        private final String groupId;
        private final String memberId;
        private final int generationId;
        private final long rebalanceTimeoutMs;
        private SyncResult result;
        private volatile DelayedResponse response;

        private PendingSync(String groupId, String memberId, int generationId, long rebalanceTimeoutMs) {
            this.groupId = groupId;
            this.memberId = memberId;
            this.generationId = generationId;
            this.rebalanceTimeoutMs = rebalanceTimeoutMs;
        }

        public long timeoutMs() {
            return rebalanceTimeoutMs;
        }

        public boolean isComplete() {
            synchronized (GroupCoordinator.this) {
                return result != null;
            }
        }

        public SyncResult result() {
            synchronized (GroupCoordinator.this) {
                return result;
            }
        }

        public SyncResult timeoutResult() {
            synchronized (GroupCoordinator.this) {
                if (result == null) {
                    Group group = groups.get(groupId);
                    if (group != null && group.generationId == generationId
                            && group.state == State.COMPLETING_REBALANCE) {
                        expireSync(group);
                    }
                    if (result == null) {
                        result = SyncResult.error(ErrorCode.REBALANCE_IN_PROGRESS);
                    }
                }
                return result;
            }
        }

        public void attach(DelayedResponse delayed) {
            synchronized (GroupCoordinator.this) {
                this.response = delayed;
            }
            if (isComplete()) {
                delayed.tryComplete();
            }
        }

        private void signal() {
            DelayedResponse current = response;
            if (current != null) {
                current.tryComplete();
            }
        }
    }
}
