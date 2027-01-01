# 06 — Committed offsets

A consumer group has two kinds of memory. The membership machine
(`docs/05-rebalance.md`) is in memory and rebuilt every time consumers rejoin. The
other kind — **where each group stopped reading** — must outlive the broker process
itself. Kafka calls those *committed offsets* and keeps them in a compacted
internal topic, `__consumer_offsets`. Two APIs carry them: **OffsetCommit** (key 8,
v2–7) writes a group's position, and **OffsetFetch** (key 9, v1–5) answers it — the
same answer `kafka-consumer-groups.sh --describe` prints in its offset columns.

The rule that shapes the subsystem is the write path's rule again: the broker never
invents a format. The durable state is a **real record-batch log** — magic-2
batches, the same CRC-32C validation, torn-tail truncation and offset continuity as
a user topic — compacted at startup to one record per key. Kafka's own
`kafka-dump-log.sh` reads it.

## The path, end to end

```
 consumer's commit (auto-commit or commitSync)  →  OffsetCommit v2–7 (key 8)
   group_id, generation_id (-1 + empty member_id = simple commit),
   member_id, group_instance_id (v7+), retention_time_ms (v2–4, ignored),
   topics[] { name, partitions[] { index, committed_offset,
              committed_leader_epoch (v6+), committed_metadata (nullable) } }
        │
        ▼
 ┌────────────────────────────────────────────┐  per partition, in request order:
 │ OffsetCommitHandler                        │  1. topic/partition does not exist → 3
 │  error precedence: KafkaApis →             │     (rejected before the coordinator, so an
 │  coordinator → store                       │     all-invalid request never registers a group)
 └───────────────┬────────────────────────────┘  2. the one coordinator verdict (all remaining
                 ▼                                  partitions share it)
 ┌────────────────────────────────────────────┐  3. metadata > 4096 chars → 12, that partition
 │ GroupCoordinator.validateOffsetCommit      │     is not stored, siblings still commit
 │  unknown group + gen < 0 → accept, Empty   │  4. stored
 │  unknown group + gen ≥ 0 → 22              │
 │  non-empty group + simple commit → 25      │  response: throttle_time_ms (v3+),
 │  static mapping 25/82 · member 25 · gen 22 │  topics[] { name, partitions[] { index, error } }
 │  COMPLETING_REBALANCE → 27                 │  — no top-level error field
 │  STABLE / PREPARING → accept, refresh      │
 └───────────────┬────────────────────────────┘
                 ▼
 ┌────────────────────────────────────────────┐  key   = string group | string topic | int32 partition
 │ OffsetStore.commit → OffsetsLog.append     │  value = int64 offset | int32 leader_epoch
 │  RecordBatchWriter: one magic-2 record     │          | string metadata | int64 commit_timestamp
 │  per batch, baseOffset patched by the log  │
 │  → fsync (per-batch policy) → in-memory    │  <log.dirs>/__consumer_offsets-0/
 │  map updated → acknowledge                 │      00000000000000000000.log
 └───────────────┬────────────────────────────┘
                 ▼
      broker restart / startup
 ┌────────────────────────────────────────────┐
 │ OffsetsLog.open → LogSegment recovery walk │  CRC per batch, torn tail truncated,
 │  → replay and decode every entry           │  offset continuity enforced
 │  → OffsetStore map → compact():            │
 │     keep last entry per key; if anything   │
 │     dropped, rewrite through a temp       │
 │     segment and atomically rename it over  │
 │     the log; stale index deleted/rebuilt   │
 └───────────────┬────────────────────────────┘
                 ▼
 OffsetFetch v1–5 (key 9)  →  OffsetFetchHandler  →  the map
   request: group_id, topics[] { name, partition_indexes[] }   (v2+: nullable, -1 = all)
   response: throttle_time_ms (v3+), topics[] { name, partitions[] { index,
             committed_offset, committed_leader_epoch (v5+), metadata, error_code } },
             top-level error_code (v2+, always 0 — one coordinator)
```

## Every request, its window, and its errors

| API | key | versions | shape notes |
|---|---|---|---|
| OffsetCommit | 8 | 2–7 | `group_instance_id` enters at v7; `retention_time_ms` exists only in v2–4 and is ignored (broker-side retention since v5); `committed_leader_epoch` enters at v6; response throttle at v3+; per-partition errors only |
| OffsetFetch | 9 | 1–5 | nullable topics array from v2 (`-1` count = all committed); throttle at v3+; top-level error at v2+, leader epoch at v5+; never validates that the topic exists |

| code | name | where it is produced |
|---|---|---|
| 3 | `UNKNOWN_TOPIC_OR_PARTITION` | OffsetCommit for a topic/partition the catalog does not have |
| 12 | `OFFSET_METADATA_TOO_LARGE` | commit metadata longer than 4096 characters (Kafka's default `offset.metadata.max.bytes`; 4096 accepted) |
| 22 | `ILLEGAL_GENERATION` | member commit with a stale generation; unknown group with generation ≥ 0 |
| 25 | `UNKNOWN_MEMBER_ID` | simple commit against a non-empty group; unknown member; unmapped static instance id |
| 27 | `REBALANCE_IN_PROGRESS` | member commit while the group is COMPLETING_REBALANCE |
| 82 | `FENCED_INSTANCE_ID` | member id carrying another member's static `group.instance.id` |

Shapes, success values, error precedence and validation order were pinned against
raw-frame probes of reference Kafka 3.9 on 9093 (30 Dec) and Kafka 3.9's
`KafkaApis.scala`, `GroupCoordinator.scala` and `GroupMetadataManager.scala`.

## The decisions worth defending

**The offsets log is a real record-batch log, not a private file format.** Entries
are magic-2 record batches in `<log.dirs>/__consumer_offsets-0/00000000000000000000.log`,
written by `record/RecordBatchWriter` and read back through the
same `LogSegment` recovery walk as any partition: every batch's CRC-32C is checked,
a torn trailing batch is truncated on open, the next append continues the offset
sequence. Castle is the *producer* of its own internal topic — as Kafka's
GroupMetadataManager is of `__consumer_offsets` — which is why the record writer
lives in `src/main`; producer-supplied data batches are still stored verbatim and
never re-serialised. The payoff is that a second on-disk format does not exist:
`kafka-dump-log.sh --print-data-log` reads the file (`magic: 2`, `isvalid: true`).

**Compaction is a startup pass with an atomic-rename swap, not a cleaner thread.**
A compacted topic keeps only the latest value per key. Kafka runs a cleaner
continuously; castle replays the log at startup, keeps the last entry per
byte-identical key, and — only if something was dropped — rewrites the log through
a temporary segment and atomically renames it over the live one. A crash before the
rename leaves the old log intact; a crash after it leaves the compacted log; a
leftover `compaction/` directory is deleted before a rebuild and in a `finally` on
every outcome, and a failed rename reopens the old log and surfaces the failure.
The stale index is deleted and rebuilt. Trade-off accepted and stated: intra-run the
log grows per commit, not per key; after a restart it holds one record per key.

**One partition, and the key/value bytes are castle's own layout.** Kafka hashes
group ids across 50 offsets partitions; castle is one broker, so one partition
(`__consumer_offsets-0`) is enough. Only castle reads the record bytes:
`key = string group_id | string topic | int32 partition`,
`value = int64 offset | int32 leader_epoch | string metadata | int64 commit_timestamp`.
A null commit metadata is stored as `""` — the value Kafka answered to an OffsetFetch
after a null-metadata commit, pinned on 9093.

**Only offsets are durable; membership is not.** Every commit appends one record and
returns only after the log fsyncs it, so an acknowledged OffsetCommit survives a
crash or restart. Group membership, generation and assignment stay in memory (Week
5): right after a restart `DescribeGroups` reports the group as Dead until consumers
rejoin, while `OffsetFetch` already answers the committed offsets and a fresh
consumer resumes at them. Kafka also stores group metadata in `__consumer_offsets`;
castle stores only offsets — membership is rebuilt by the rejoin every consumer does
after a coordinator change anyway.

**Error precedence is KafkaApis, then the coordinator, then the store.** A partition
whose topic/partition is unknown gets 3 and never reaches the coordinator (so a
request whose partitions are all unknown does not register the group). The remaining
partitions share one coordinator verdict: `validateOffsetCommit` mirrors Kafka's
gate — an empty group id is legal for the offset APIs (no 24); an unknown group
accepts generation < 0 (simple commit / admin client) and is registered Empty, and
rejects generation ≥ 0 with 22; a known Empty group accepts a simple commit; a
non-empty group rejects one with 25; a member commit checks the static instance
mapping (25/82) and the member id (25) **before** the generation (22);
COMPLETING_REBALANCE answers 27; STABLE and PREPARING_REBALANCE accept and refresh
the member's session deadline. Then metadata over 4096 characters answers 12 for
that partition without storing it; siblings still commit. The response keeps the
request's topic/partition order (Kafka's own builder merges unknown-topic partitions
first; that order is an artifact, not a contract).

**OffsetFetch answers in the shapes Kafka answers.** A requested partition with no
commit is `offset -1, leader epoch -1 (v5+), metadata "", error 0` — the client then
applies `auto.offset.reset`. A null topics array (v2+) answers only the partitions
the group has committed, in insertion order; an unknown group answers empty for null
topics and the -1 echo for an explicit request; an empty group id is an ordinary key
(commits under `""` are fetched back); topic existence is never validated; v1 has no
throttle, no top-level error and no leader epoch.

## Checkpoint 6 — two consumers, a kill, and a resume

**The checkpoint, stated:** two official consumers share four partitions, survive
one being killed, and resume from committed offsets.

The unit tests pin the edges: `OffsetCommitHandlerTest` (16) — every version v2–7,
null metadata, unknown topic/partition 3 without registering the group, mixed order,
empty group id, malformed counts, simple commit vs member commits, generation 22/25,
COMPLETING 27, PREPARING accepting and refreshing the deadline, static fencing
25/82/0, the 4096/4097 metadata boundary; `OffsetFetchHandlerTest` (8) — v1 shape,
v2–5 guards, null topics, unknown group, empty group id, unknown-topic echo, order;
`OffsetsLogTest` (10) — append/replay, the file is CRC-valid magic-2 batches, reopen
continues, compaction last-per-key and shrink, a failed rename reopens the old log,
torn/CRC-invalid tails truncate, a leftover temp dir is ignored and cleaned;
`RecordBatchWriterTest` (5) — round trip, single record, null key/value, wide
varints, empty refused; `GroupStateMachineTest` (7) — the six state transitions and
expiry on the membership machine the offsets ride on.

The official client proves it end to end. **`OffsetResumeIT`**: official producer,
then two official consumers in a group across a broker restart — the committed
offset wins over `--from-beginning`; `AdminClient.listConsumerGroupOffsets`
(OffsetFetch v5) sees the committed offset. **`TwoConsumerKillIT`** (3 tests): two
`KafkaConsumer`s split four partitions 2/2; after one is SIGKILLed the survivor
takes all four in a new generation (measured 5.9–6.9 s against the 3× session-timeout
18 s budget), asks OffsetFetch for the dead member's partitions and seeks to the
committed offset — it **never replays** the committed range (offsets 10–19 is B's
work; A's history for B's partitions is {0..9, 20..24}).

The CLI proof ran castle on 9092 (scratch log dir) with topic `castle-offsets-demo`,
ten records, group `castle-offsets-demo-group`:

```
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 \
    --topic castle-offsets-demo --group castle-offsets-demo-group \
    --from-beginning --max-messages 5
  → message-1 … message-5; request log: OffsetFetch v5, ListOffsets v5,
    OffsetCommit v7 (respBytes 39)

kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe \
    --group castle-offsets-demo-group
  → CURRENT-OFFSET 5  LOG-END-OFFSET 10  LAG 5

# SIGTERM, restart on the same data dir, same consumer with --from-beginning

  → message-6 … message-10   (resumed, not replayed: the committed offset 5 wins)
  → --describe: 10 / 10 / 0
  → a second restart compacted the offsets log: 286 bytes → 143 bytes

kafka-dump-log.sh --print-data-log --files .../__consumer_offsets-0/00000000000000000000.log
  → baseOffset: 0 lastOffset: 0 count: 1 … magic: 2 … isvalid: true
    keySize: 52 valueSize: 22, key = castle-offsets-demo-group | castle-offsets-demo
```

After the 31 Dec harden, a restart also rebuilds the topic catalog from the partition
directory names: `kafka-topics.sh --list` and `kafka-get-offsets.sh` answer
immediately, and `kafka-consumer-groups.sh --describe` no longer fails with
UnknownTopicOrPartition (the group describes Dead until a consumer rejoins, offsets
intact).
