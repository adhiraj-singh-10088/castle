# 05 — The rebalance

A consumer group answers "how do several consumers share a topic without reading the
same record twice?" Kafka's classic protocol splits the question in two: the broker
runs a **membership state machine** (the group coordinator), and one of the clients
— the group leader, an ordinary consumer — computes the partition assignment from
the members' subscriptions. The broker collects subscriptions, elects the leader,
hands it everyone's metadata, and relays the assignment it computed. That is the
write path's rule again: the broker stores and relays bytes it does not decode.

`GroupCoordinator` is that state machine, in memory: a group moves
`EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE` and gains a
generation on every completed rebalance. It keeps members (member id, nullable
`group_instance_id`, ordered name→metadata protocols, session/rebalance timeouts,
awaiting-join flag, stored assignment), KIP-394 pending member ids, and pending
join/sync waiters. A waiter is not a thread: it is a `DelayedResponse` on the
connection thread that sent the request, bounded by the group's rebalance timeout.
Offsets are a separate concern — see `docs/06-offsets.md`.

## The path, end to end

```
 consumer's join (official KafkaConsumer)
        │  1. FindCoordinator v2 — key 10: this broker answers for every group
        ▼
 ┌───────────────────────────────────┐
 │ JoinGroupHandler  (key 11, v0–5)  │  v4+ empty member id → 79 + member-<uuid>
 │  GroupCoordinator.join            │  (KIP-394: the second request joins for real)
 └────────────────┬──────────────────┘
                  ▼
     EMPTY / STABLE / COMPLETING → PREPARING_REBALANCE
     startRebalance: every member awaitingJoin = false, assignment cleared
                  │  this member rejoined; its peers still owe a JoinGroup
                  ▼
 ┌───────────────────────────────────┐   PendingJoin → DelayedResponse (the connection
 │ join() returns Delayed            │   thread waits). Bound = max rebalance_timeout_ms
 │                                   │   over the members; on the deadline expireJoin
 └────────────────┬──────────────────┘   drops whoever never rejoined
                  │  allMembersJoined — or the rebalance timeout expired
                  ▼
 ┌───────────────────────────────────┐   selectProtocol: the names every member offers;
 │ completeRebalance                 │   each member votes its first common name; most
 │  generation++ · leader · COMPLETING│   votes wins, tie → earliest member in join
 └────────────────┬──────────────────┘   order. Leader = old leader if it rejoined,
                  ▼                      else the first rejoined member
   JoinGroup answers: the leader gets members[] (every member's metadata for the
   selected protocol); followers get an empty list. Generation and leader id.
                  │
                  │  2. the leader computes partitions client-side, then SyncGroup v3
                  ▼
 ┌───────────────────────────────────┐   the leader's request carries memberId → bytes
 │ SyncGroupHandler  (key 14, v0–3)  │   for every member; the coordinator stores each
 │  GroupCoordinator.sync            │   blob unchanged, empty blob for anyone missing
 └────────────────┬──────────────────┘   a follower's SyncGroup waits as PendingSync
                  ▼
               STABLE   Heartbeat (key 12, v0–3) every heartbeat.interval.ms → error 0
                  │
        ┌─────────┴──────────┐
        ▼                    ▼
  Heartbeat 27 while    LeaveGroup v3 (close)  or  the session deadline passes
  PREPARING — the       → removeMember: its own pending waiters get 25; a
  consumer rejoins        STABLE/COMPLETING group → PREPARING_REBALANCE
                          (last member out → Empty, generation bumped)
```

Two facts about the diagram matter more than the boxes:

- **The waiting is the connection thread, not a scheduler.** A JoinGroup that cannot
  complete yet and a follower's SyncGroup each return a pending waiter that the
  handler wraps in a `DelayedResponse` bounded by the group's rebalance timeout; the
  connection thread's own wait is the timer. Session expiry is a separate per-member
  deadline, swept at the head of every coordinator call.
- **Nothing on this path parses subscription or assignment payloads.** Member
  metadata goes to the leader verbatim; the leader's map is stored byte-for-byte and
  echoed to its owner. No `ConsumerProtocolSubscription` or
  `ConsumerProtocolAssignment` is ever constructed here.

DescribeGroups (key 15) is the read side: it answers from what the machine holds.

## Every request, its window, and its errors

castle advertises six group APIs, each capped below its first flexible form:

| API | key | versions | effect on the group |
|---|---|---|---|
| FindCoordinator | 10 | 0–2 | every group key resolves to this single broker; `key_type` 1 (transaction) → 16, unknown type → 42 |
| JoinGroup | 11 | 0–5 | join / rejoin, open a rebalance, or wait; v4+ KIP-394 handshake; v5 static identity |
| SyncGroup | 14 | 0–3 | the leader supplies the assignment map; COMPLETING → STABLE |
| Heartbeat | 12 | 0–3 | refresh the session deadline; answer 0 in STABLE/COMPLETING, 27 in PREPARING |
| LeaveGroup | 13 | 0–3 | remove one member (v0–2) or a batch of identities (v3) |
| DescribeGroups | 15 | 0–4 | read state, protocol type, selected assignor, members, assignment |

Kafka's error codes, and Kafka's order: member identity before generation, static
fencing before both.

| code | name | where it is produced |
|---|---|---|
| 16 | `NOT_COORDINATOR` | FindCoordinator with a transactional `key_type` |
| 22 | `ILLEGAL_GENERATION` | SyncGroup/Heartbeat generation mismatch |
| 23 | `INCONSISTENT_GROUP_PROTOCOL` | JoinGroup protocol type or offer set no member can support |
| 24 | `INVALID_GROUP_ID` | empty group id |
| 25 | `UNKNOWN_MEMBER_ID` | unknown/expired member, unknown group, a removed member's pending waiter |
| 26 | `INVALID_SESSION_TIMEOUT` | JoinGroup `session_timeout_ms` outside 6000–1,800,000 |
| 27 | `REBALANCE_IN_PROGRESS` | Heartbeat or SyncGroup in PREPARING; a SyncGroup that timed out waiting for its leader |
| 79 | `MEMBER_ID_REQUIRED` | v4+ dynamic JoinGroup with an empty member id |
| 82 | `FENCED_INSTANCE_ID` | a static `group.instance.id` that belongs to a different member |

## The decisions worth defending

**The broker never assigns partitions.** The leader is a consumer, not a broker
agent. `completeRebalance` picks the assignor and puts every member's metadata for
it into the leader's JoinGroup response; the leader runs RangeAssignor (or whatever
it selected) over those subscriptions and returns one SyncGroup map. `sync` copies
`assignments.get(memberId)` into each member's stored assignment — a missing member
gets an empty blob — moves the group to STABLE, and answers waiting followers from
their stored bytes. DescribeGroups later returns those bytes as `member_assignment`
alongside the subscription as `member_metadata` while STABLE. castle never learns
the assignor's algorithm: the split the AdminClient sees is the official client's
own.

**Liveness is a deadline, not a background thread.** Each member has a
`heartbeatDeadlineNanos` from an injectable nanosecond clock (default
`System::nanoTime`, deterministic in tests) plus its session timeout. The deadline
is refreshed by an accepted Heartbeat in *any* non-empty state — 0 in STABLE, 0 in
COMPLETING_REBALANCE, 27 in PREPARING_REBALANCE — and by a JoinGroup and a completed
SyncGroup. Every public coordinator entry point begins with `expireExpiredMembers()`,
which sweeps all groups and removes expired members through the same `removeMember`
path as an explicit leave. Kafka schedules a per-member timer; here a survivor's
heartbeat every second drives the sweep, which is why a crashed consumer needs no
LeaveGroup: the next heartbeat sweeps it, moves the group to PREPARING_REBALANCE
and returns 27 — the signal to rejoin.

**The rebalance timeout drops only the members that did not rejoin.** A waiter's
bound is the group's rebalance timeout, recomputed as the maximum over members
whenever a rebalance starts or a member joins. On the `DelayedResponse` deadline,
`PendingJoin.timeoutResult()` runs `expireJoin`: members still `!awaitingJoin` are
removed, then the rebalance completes with those that rejoined. A follower whose
SyncGroup outlives the deadline enters `expireSync`: waiting syncs get 27, the
group returns to PREPARING_REBALANCE with awaiting-join cleared, and no member is
removed. The two timeouts split Kafka's way: rebalance timeout decides who has
caught up, session timeout decides who is dead.

**Validation order is member first, generation second — static fencing before
both.** Heartbeat checks empty group id → 24, unknown group → 25, the static mapping
(unmapped 25, another member's instance 82), the member id → 25, then the generation
→ 22, then answers by state. SyncGroup checks the same way (25/82 before 22, 27 in
PREPARING). JoinGroup adds empty group id 24, session timeout outside
6000–1,800,000 → 26, unsupported protocol type/offers → 23, unknown member 25,
fenced static identity 82. Every step of that order was pinned against Kafka 3.9 on
9093 rather than inferred.

**KIP-394 makes a dynamic identity a two-request handshake; static membership is
one request.** Since v4, a dynamic join with an empty member id is not a join: the
coordinator records a generated `member-<uuid>` in `pendingMemberIds` and answers
79 `MEMBER_ID_REQUIRED`. The next request carries that id, leaves the pending set
and becomes a real member. With v5's `group.instance.id` the instance id *is* the
identity: a fresh join replaces any previous member holding it; a request with a
known member id whose instance id belongs to another member is 82. LeaveGroup can
also drop a pending id, abandoning the handshake.

**A rebalance is opened by a change in membership or in what a member offers.** In
STABLE a new member, the leader rejoining (a topic-metadata refresh), or a follower
whose protocols differ starts one; a follower rejoining with identical protocols is
answered immediately at the current generation — it missed its response, not the
rebalance. COMPLETING applies the same protocol check; a change fails pending syncs
with 27 and opens a rebalance. In EMPTY a fresh join completes at once; in PREPARING
a rejoin marks `awaitingJoin` and may raise the timeout. Once everyone has rejoined
the rebalance completes: generation++, protocol chosen, leader elected, state
COMPLETING_REBALANCE, assignments cleared, pending JoinGroups resolved.

**The assignor is chosen by a vote, and the old leader keeps its chair if it
rejoined.** Candidates are the names *every* member offers, in the first member's
preference order. Each member votes for its first candidate; most votes wins, and
ties go to the earliest member in join order because votes are counted in that
order with a strict greater-than. The leader is the old leader if it rejoined, else
the first rejoined member.

**LeaveGroup is two wire shapes behind one state transition.** v0–2 carries one
`member_id` and can hold only one top-level error, so the handler flattens the lone
member's error to the top level; v3 carries identity pairs (`member_id`, nullable
`group_instance_id`) with a per-member error inside top-level 0. Both call
`removeMember`, which resolves that member's pending join/sync waiters with 25;
empties a group whose last member left (generation bumped, leader/protocol cleared,
`protocolType` **kept** — describe of an emptied group still shows "consumer"); or
moves STABLE/COMPLETING to PREPARING_REBALANCE, completing a PREPARING group whose
survivors have all rejoined. Static administrative removal is the same call with an
empty member id and a `group.instance.id`.

**DescribeGroups reads the state machine, and its schema has no generation id.** It
reports Kafka's state strings (Stable, CompletingRebalance, PreparingRebalance,
Empty, Dead for an unknown group), protocol type, and the assignor only while
STABLE. Each member carries member id, `group_instance_id` (v4+), `client_id` from
the JoinGroup request header, `client_host` from the peer address (`/127.0.0.1` on
loopback), and metadata plus assignment — empty bytes outside STABLE. v3+
`authorized_operations` is `INT32_MIN` (Metadata's no-ACL convention); the reference
broker returned a bitset only because its default authorizer allows everything.
Generation is asserted via JoinGroup/SyncGroup responses and coordinator tests,
never via describe.

**Errors and shapes are pinned to the reference broker, not guessed.** The
`MEMBER_ID_REQUIRED` fields, the 23/24/25/26 error shapes, validation order, v0–2
LeaveGroup flattening, and the Dead / `INT32_MIN` describe answers were read from
raw-frame probes of Kafka 3.9 on 9093 (28–29 Dec) and are asserted in the handler
tests.

## Checkpoint 5 — one consumer holds its partitions

The unit tests pin the edges: `JoinGroupHandlerTest` (14) the KIP-394 handshake,
protocol voting and tie-break, the rebalance timeout dropping a non-rejoining
member, static joins and fencing; `SyncGroupHandlerTest` (6) the relayed assignment,
waiting follower, empty blob, STABLE resync and error shapes; `HeartbeatHandlerTest`
(6) the 0/27 answers and validation order; `LeaveGroupHandlerTest` (7) flattening,
batch, pending-id and static removal, survivor rebalance; `DescribeGroupsHandlerTest`
(6) STABLE across v0–4, empty metadata, Dead/Empty and the v4 instance id;
`SessionExpiryTest` (5) the fake clock: heartbeat refresh, dead follower swept by a
survivor, leader handover, expiry mid-rebalance, last member → Empty.

The official client proves it end to end. `ConsumerHeartbeatIT` runs one
`KafkaConsumer` on a two-partition topic with `session.timeout.ms=6000`,
`heartbeat.interval.ms=1000` for 12 s (two session timeouts) and asserts member id,
generation and assignment never change; `AdminClient.describeConsumerGroups` shows
STABLE, range, one member, both partitions; close sends LeaveGroup and the group
becomes Empty with zero members. `TwoConsumerKillIT` runs two consumers over four
partitions to a disjoint 2/2 split, then reassigns all four to the survivor in both
scenarios — a graceful close (LeaveGroup) and a SIGKILLed child-JVM consumer (no
LeaveGroup: the 6000 ms session expires, the survivor's heartbeat gets 27, it
rejoins). No partition is ever held by both.

The CLI proof ran castle on 9092 (scratch log dir) with topic `castle-hb-demo`,
four partitions:

```
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 \
    --group castle-checkpoint5-group --from-beginning --timeout-ms 70000 \
    --consumer-property session.timeout.ms=6000 \
    --consumer-property heartbeat.interval.ms=1000
  → ran 70 s; request log: JoinGroup v5 (79 → join) → SyncGroup v3 →
    Heartbeat v3 every ~1 s (respBytes 6, error 0), no rejoin

kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe \
    --group castle-checkpoint5-group --state
  → Stable, assignor range, #MEMBERS 1

kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe \
    --group castle-checkpoint5-group --members --verbose
  → CONSUMER-ID member-…, HOST /127.0.0.1, CLIENT-ID console-consumer,
    #PARTITIONS 4, ASSIGNMENT (0,1,2,3)
```

On exit the consumer's LeaveGroup v3 was answered (`respBytes 59`) and `--state`
showed "no active members" with `Empty`, zero members. The default `--describe`
offset columns are a different API (committed offsets via OffsetFetch), not
DescribeGroups; this proof deliberately uses `--state` and `--members --verbose`,
and the generation is evidenced by the JoinGroup/SyncGroup traffic and the
coordinator tests since DescribeGroups carries no generation field.

**The checkpoint, stated:** one official consumer holds all four partitions across
many session timeouts on heartbeats alone; a close or crash hands them to a
survivor in a new generation, never to both.
