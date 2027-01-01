# castle

[![CI](https://github.com/adhiraj-singh-10088/castle/actions/workflows/ci.yml/badge.svg)](https://github.com/adhiraj-singh-10088/castle/actions/workflows/ci.yml)

A Kafka-compatible message broker written from the wire protocol up in Java 21.
The only client is the **official Apache Kafka client library** — `kafka-clients` 3.9:
its producers, consumers and admin client, and the Kafka CLI tools, talk to castle
unmodified. There is no custom client to hide incompatibilities behind.

**Status (Week 6 of `PLAN.md`, 1 Jan 2027):** wire protocol, log storage, consumer
groups and committed offsets are built and verified against the official client
(Checkpoints 1–6). Next: replication across three brokers (Weeks 7–8), then the
benchmark numbers (Week 9). `mvn verify` → 230 unit + 19 integration tests green.

## Why this exists

A "build your own server" project usually also writes its own client, shaped by the
same wrong assumptions — nothing external validates the design. castle inverts that:
the deliverable is **interoperability**. If a byte is wrong, the official library
rejects it and the demo dies. Real Kafka 3.9 on port 9093 is the byte-level oracle.

The idea fits in four sentences, and everything else falls out of them:

> **The broker is a dumb append-only log plus a lookup table. All the intelligence
> lives in the client.**

- **The broker never parses a record.** It validates a batch header and CRC-32C,
  appends the bytes verbatim, and indexes one number: the base offset.
- **The broker never assigns partitions.** It runs a membership state machine and
  relays an opaque assignment blob that the client-side group leader computed.
- **A replica is just a consumer with a broker id** — the same Fetch API with
  `replica_id` set *(Weeks 7–8)*.
- **`acks=all` is a statement about the high watermark, and the high watermark is a
  statement about the ISR** *(Weeks 7–8)*.

## Quick start — run it in 5 minutes

**Prerequisites:** JDK 21 and Maven 3.8+. For the client commands in steps 2–3 you
also need Apache Kafka 3.9's CLI tools (they ship with the Kafka distribution —
install steps and the 9093 reference-broker config are in
[`docs/dev-setup.md`](docs/dev-setup.md); this repo's machine keeps them at
`~/tools/kafka-3.9.0`).

All commands run from the repository root.

### 1. Build and start the broker

```bash
mvn verify                    # all tests, ~1 min; first run downloads plugins
mvn -q compile                # skip tests for a quick start
java -cp target/classes com.castle.Broker
```

castle listens on **127.0.0.1:9092** and prints a one-line startup banner (listen
address, `log.dirs`, segment size, fsync policy). Stop it with Ctrl-C or SIGTERM —
both run a graceful shutdown: stop accepting, drain in-flight requests, close logs.

### 2. Produce and consume with the official tools

In a second terminal, with Kafka 3.9's `bin/` on `PATH`:

```bash
export PATH=$HOME/tools/kafka-3.9.0/bin:$PATH
K=127.0.0.1:9092

kafka-topics.sh --bootstrap-server $K --create --topic quickstart --partitions 1 --replication-factor 1
seq 1 10 | sed 's/^/message-/' | kafka-console-producer.sh --bootstrap-server $K --topic quickstart
kafka-console-consumer.sh --bootstrap-server $K --topic quickstart --from-beginning --max-messages 10
```

Expected: `Created topic quickstart.`, then `message-1` … `message-10`, then
`Processed a total of 10 messages`.

### 3. A consumer group, its committed offsets, and Kafka's dump tool

```bash
# a named group reads the first five records and commits offset 5
kafka-console-consumer.sh --bootstrap-server $K --topic quickstart \
    --group quickstart-group --from-beginning --max-messages 5
kafka-consumer-groups.sh --bootstrap-server $K --describe --group quickstart-group
# → CURRENT-OFFSET 5, LOG-END-OFFSET 10, LAG 5

# Kafka's own tool reads castle's segment file — no CRC errors
kafka-dump-log.sh --files data/quickstart-0/00000000000000000000.log --print-data-log
```

The dump shows the batch header with `isvalid: true`, `magic: 2`, and the ten
`message-N` payloads. Restarting castle keeps the topic (rebuilt from the partition
directory names) and the committed offset (replayed from the offsets log); a
consumer in `quickstart-group` resumes at `message-6`.

### Configuration

`server.properties` in the working directory (Kafka-style `key=value`, `#` comments)
is read at startup; pass another file with
`java -cp target/classes com.castle.Broker path/to/server.properties`. Keys:
`castle.host` (default `127.0.0.1`), `castle.port` (`9092`), `broker.id` (`1`),
`cluster.id`, `num.partitions` (default partition count for auto-created topics),
`log.dirs` (`data`, gitignored). `-Dcastle.host=` / `-Dcastle.port=` system
properties override the file (that is how the tests start a broker on port 0).

castle is the broker on **9092**; the reference Kafka 3.9 oracle lives on **9093**
and is never swapped with it.

## What works

### Coverage matrix — wire protocol

ApiVersions advertises exactly these 15 APIs, each capped one version below its first
flexible version (fixed-width encoding only). An unknown API key, or an out-of-window
version on a known key, closes the connection like Kafka's SocketServer; only
ApiVersions answers an unsupported request version with `UNSUPPORTED_VERSION` (35)
plus a v0-format API list so every client can negotiate down.

| API | Key | Versions | Client path and what is verified |
|---|---|---|---|
| ApiVersions | 18 | 0–2 | every client's first request; the v4 → 35 → v2 downgrade handshake |
| Metadata | 3 | 0–8 | bootstrap discovery, `AdminClient.listTopics` / `describeCluster`, `kafka-topics.sh`; auto-create; leader/replicas/ISR (single broker: node 1) |
| CreateTopics | 19 | 0–4 | `kafka-topics.sh --create`, `AdminClient.createTopics`, `validate_only`, duplicate → topic-exists error |
| InitProducerId | 22 | 0–1 | the default idempotent `KafkaProducer`; non-null transactional id → `NOT_COORDINATOR` (transactions are out of scope) |
| Produce | 0 | 3–8 | `KafkaProducer`, `kafka-console-producer.sh`; acks 0 / 1 / all; batch header + CRC-32C validated, records never decoded |
| Fetch | 1 | 4–11 | `KafkaConsumer`, `kafka-console-consumer.sh`; zero-copy file slices; delayed fetch on `min_bytes` / `max_wait_ms`; `session_id` 0 (sessionless) |
| ListOffsets | 2 | 1–5 | `seekToBeginning` / `seekToEnd`, `auto.offset.reset`, `kafka-get-offsets.sh`; earliest (−2) and latest (−1) |
| FindCoordinator | 10 | 0–2 | group coordinator lookup; every group key resolves to this broker |
| JoinGroup | 11 | 0–5 | group membership state machine; KIP-394 member-id handshake (v4+), static membership (v5) + fencing |
| SyncGroup | 14 | 0–3 | opaque assignment relay from the client-side leader; delayed follower wait |
| Heartbeat | 12 | 0–3 | session liveness: 0 while stable/completing, 27 while preparing a rebalance |
| LeaveGroup | 13 | 0–3 | graceful close; static member removal; v3 batch member list |
| DescribeGroups | 15 | 0–4 | `AdminClient.describeConsumerGroups`, `kafka-consumer-groups.sh --describe --state/--members` |
| OffsetCommit | 8 | 2–7 | consumer commits persisted to a `__consumer_offsets`-style log; every partition answered in order |
| OffsetFetch | 9 | 1–5 | the consumer's resume point and `kafka-consumer-groups.sh --describe` offset columns |

Shapes, error codes and validation order are pinned against raw-frame probes of
reference Kafka 3.9 on 9093 — for example unknown topic or partition → 3, offset
outside the log range → 1 (`OFFSET_OUT_OF_RANGE`), unknown member / stale
generation → 25 / 22, rebalance in progress → 27, metadata over 4096 characters →
12.

### Broker features

| Area | What is built | Verified by |
|---|---|---|
| Storage | segmented append-only log; record batch v2 header + CRC-32C; base-offset assignment; sparse offset index (~1 entry per 4 KB) with rebuild-on-scan; segment rolling by size; **fsync per batch** by default | `LogSegmentTest`, `PartitionLogTest`, `RecordBatch*Test`, `kafka-dump-log.sh` |
| Crash recovery | on open, the restore walk truncates a torn, unparseable, CRC-invalid or offset-discontinuous trailing batch; index entries are validated against the log | `PartitionLogTest`, `CrashWriter` (`kill -9` mid-write) |
| Read path | Fetch returns whole batches as file slices; `FileChannel.transferTo` → `sendfile(2)` on Linux; the first batch containing `fetch_offset` is always returned; `max_bytes` caps the rest | `LogRangeTest`, `ConsumerIT`, `FetchThroughputBenchmark` (1.9–2.0× vs heap copy) |
| Metadata | in-memory topic catalog rebuilt at startup from `<log.dirs>/<topic>-<partition>/` directory names (highest partition index + 1); auto-create gets 1 partition | `TopicCatalogTest`, `AdminClientIT` |
| Consumer groups | `EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE` with generations; protocol voting; session expiry by deadline sweep (no timer thread); KIP-394 + static membership; opaque SyncGroup relay | `GroupStateMachineTest`, `SessionExpiryTest`, handler tests, `ConsumerGroupIT`, `ConsumerHeartbeatIT` |
| Committed offsets | `OffsetCommit`/`OffsetFetch`; offsets stored as magic-2 record batches in `<log.dirs>/__consumer_offsets-0/`, fsynced before the ack; startup replay + compaction (one record per key, temp segment + atomic rename); resume across a broker restart | `OffsetsLogTest`, `RecordBatchWriterTest`, offset handler tests, `OffsetResumeIT` |
| Kill/rebalance | two official consumers split four partitions; graceful close or SIGKILL hands them to the survivor in a new generation, resuming from the dead member's committed offsets; kill → reassignment measured at 5.9–6.9 s against a 3× session-timeout (18 s) budget | `TwoConsumerKillIT` (3 tests) |
| Lifecycle | virtual thread per connection, per-connection request ordering, one structured log line per request; graceful shutdown on SIGTERM/SIGINT; 100,000-record produce→consume in order | `ConcurrencyIT`, `EndToEnd100kIT` |
| Build | Java 21, no runtime dependencies beyond the JDK, `-Xlint:all -Werror`; `kafka-clients` 3.9 is **test scope only**; CI runs `mvn -B clean verify` on every push | `pom.xml`, `.github/workflows/ci.yml` |

### Running the tests

`mvn verify` is the definition of green. Surefire runs the unit tests (`*Test`,
230 of them); Failsafe runs the integration tests (`*IT`, 19 of them) against an
in-process castle on an ephemeral port, driven by the official `kafka-clients` 3.9
client and AdminClient: `AdminClientIT`, `ProducerIT`, `ConsumerIT`,
`EndToEnd100kIT`, `ConcurrencyIT`, `ConsumerGroupIT`, `ConsumerHeartbeatIT`,
`TwoConsumerKillIT`, `OffsetResumeIT`. A full clean verify takes about a minute.
`docs/dev-setup.md` explains how to stand up the reference Kafka 3.9 on 9093 that
supplied the golden bytes.

## What is not built yet

Planned in `PLAN.md`, not claimed here:

- **Replication (Weeks 7–8)** — three-broker process model, follower fetchers,
  ISR tracking, real high-watermark-driven `acks=all`, truncate-to-HW, `min.insync.replicas`,
  failover. Until then: one broker, `high_watermark = last_stable_offset = log end offset`,
  and `acks=all` waits for fsync rather than a replica.
- **Benchmarks and packaging (Week 9)** — throughput and p50/p99/p999 tables, the
  follower-failure latency curve, the Docker Compose stack.

Known limits of the current single-broker build:

- Topic metadata has no metadata log: a topic created with N partitions but written
  to fewer comes back with (highest written partition + 1) after a restart.
- Group membership, generation and assignment are in memory: right after a restart
  `DescribeGroups` reports the group as Dead until consumers rejoin (its committed
  offsets are intact and `OffsetFetch` answers them).
- `ListOffsets` answers earliest/latest only; a timestamp lookup returns the
  documented no-result shape.
- Fetch sessions are out of scope, so `session_id` is always 0.
- Log compaction applies only to the internal offsets log, at startup — user topics
  are never compacted.
- `DescribeConfigs` is not advertised, so `kafka-topics.sh --describe` reports it
  unsupported.
- No ACLs: `authorized_operations` is always `INT32_MIN`, and there is no
  authentication — see the cuts below.

## Deliberate scope cuts

Each of these is a decision, not an omission — and each comes with what it would
actually take:

- **No automatic controller election / KRaft.** Partition assignment is static
  (a config file once there are multiple brokers); real Kafka runs a Raft quorum for
  this, which is a separate project.
- **No transactions / exactly-once.** It needs a transaction coordinator, producer
  ids and epochs, sequence numbers, control markers and a two-phase commit across
  the group coordinator.
- **No SASL or TLS.** Any client that can open TCP to 9092 is trusted — local
  development only. Adding auth means implementing the SASL handshake state machine
  and its mechanisms.
- **No compression codecs.** Batches are stored and returned as opaque bytes, so
  compressed batches already pass through unchanged; only decoding would need codec
  implementations.
- **No flexible-version encoding.** Every API is capped one version below its first
  flexible version; supporting it means compact length strings, unsigned varints and
  tagged fields.
- **No log compaction for user topics, tiered storage, fetch sessions or quotas.**
  Each is its own subsystem; the internal offsets log is compacted at startup
  because offsets must not grow forever.
- **No timestamp-based ListOffsets.** Only earliest and latest are implemented.

## Repository layout

```
castle/
├── src/main/java/com/castle/
│   ├── protocol/   wire codec: ByteReader/ByteWriter, headers, error codes, API list
│   ├── network/    Server (SocketChannels), RequestFrame, ResponseFrame, request log
│   ├── storage/    LogSegment, OffsetIndex, PartitionLog, OffsetsLog, LogRange
│   ├── record/     record batch v2, varint, internal record writer
│   ├── broker/     handlers, TopicCatalog, BrokerState, GroupCoordinator, OffsetStore
│   └── config/     server.properties loader
├── src/test/java/com/castle/   unit tests, *IT integration tests, harness
├── docs/                       design chapters and dev setup (below)
├── PLAN.md                     the 10-week build schedule (scope authority)
└── idea.md                     why the project exists and what it deliberately cuts
```

## Docs

- [`docs/00-mental-model.md`](docs/00-mental-model.md) — the broker's four jobs, and why a log beats a queue
- [`docs/01-protocol-codec.md`](docs/01-protocol-codec.md) — framing, version negotiation, the codec discipline
- [`docs/02-record-batch.md`](docs/02-record-batch.md) — the 61-byte batch header, CRC scope, inner records
- [`docs/03-write-path.md`](docs/03-write-path.md) — Produce: validate, append verbatim, assign an offset, fsync
- [`docs/04-read-path.md`](docs/04-read-path.md) — ListOffsets, Fetch, zero-copy `sendfile`
- [`docs/05-rebalance.md`](docs/05-rebalance.md) — the consumer-group membership state machine
- [`docs/06-offsets.md`](docs/06-offsets.md) — committed offsets and the `__consumer_offsets`-style log
- [`docs/dev-setup.md`](docs/dev-setup.md) — installing and running the reference Kafka 3.9 on 9093
- [`docs/week1-review.md`](docs/week1-review.md) — Week 1 write-up: the first requests, byte for byte
