# castle — 10-week build plan

A Kafka-compatible, replicated message broker written from the wire protocol up in Java 21.

**Window:** Tue 8 Dec 2026 → Mon 15 Feb 2027 (70 days)
**Applications start:** Fri 15 Jan 2027 (background process, not a phase)
**Total effort:** ~180h, scheduled to match your week — 18h/week, no day over its budget

---

## Why the name

`castle` — from Kafka's *The Castle*. Short, memorable, distinct from "mini-kafka" repos, and it gives you a natural namespace (`com.castle.broker`). Rename now if you'd rather; do it before Day 1 or not at all.

## The project in one sentence

A single Java process that the **official** Apache Kafka client library can talk to — produce, fetch, join a consumer group, and replicate to a follower — with every byte verified against Kafka's own tools.

## The thesis that drives every week

> The broker is a dumb append-only log plus a lookup table. All the intelligence lives in the client.

Everything you write should fall out of that sentence. When it doesn't, you've misunderstood something — go back to the study block.

## Scope

**In:** wire protocol (13 APIs, non-flexible versions only), segmented append-only log, CRC-32C validation, sparse offset index, Produce/Fetch/ListOffsets, consumer-group coordinator, offset persistence, leader–follower replication, ISR, high watermark, acks=all with min ISR, crash recovery, zero-copy fetch.

**Out, and stated as out in the README:** automatic controller election, transactions/EOS, SASL/TLS, KRaft, log compaction, tiered storage, fetch sessions, flexible-version encoding. Automatic leader election is replaced by static partition assignment from a config file — a documented boundary, not a gap.

---

## Your week, every week

This plan is built around your actual availability, not a flat "2.5h/day". Every day has a fixed job, and **the job matches the energy that day can supply.**

| Day | Budget | Job |
|---|---|---|
| **Tue** | **1h** | **Read.** 45 min reading + 15 min notes in `docs/`. No code. |
| **Wed** | **1h** | **Read + tiny probe.** 45 min on a schema or source file, then a 15 min poke at the real broker. |
| **Thu** | **4h** | **Deep build.** The hard thing of the week goes here. Uninterrupted, no context switching. |
| **Fri** | **2h** | **Build continuation.** The second slice of Thursday's work. |
| **Sat** | **4h** | **Build + test.** Get it working and prove it works. |
| **Sun** | **4h** | **Integrate + demo.** End-to-end with the official client, fix what breaks. |
| **Mon** | **2h** | **Review + doc + buffer.** Write the week's `docs/` file, catch up, hit the checkpoint. |

**18h/week × 10 weeks = 180h.** In the weekly tables below, every day carries its own reading link in the **Learning resources** column — a `—` there means that day is build-only with nothing new to read. The 1-hour days are *reading days by design* — that's the only thing that fits in an hour, and it's also the thing that makes the 4-hour days productive. You learn Tuesday, you build Thursday. Nothing is read twice.

### Why this ordering works

Reading is fragmented-tolerant: you can do 45 minutes between classes and still absorb a chapter. Debugging is not. So the two low-energy days carry the reading, and the four high-energy days carry code that needs a continuous mental model. Tuesday's notes are what Thursday opens with.

### When a day collapses

It will. The rule is: **shrink, don't shift.** If Tuesday disappears, do that reading in the first 45 minutes of Thursday and drop Thursday's lowest-priority build item — never push work forward, because the buffer is Monday and Monday is already the review day.

---

## Three ground rules

1. **Every study block ends in `docs/`** — a paragraph plus a diagram. Six files total; they become the README's design chapter.
2. **Predict, then verify.** Write the byte layout on paper before implementing it, then diff against bytes captured from the real broker on **9093**. Every mismatch is the lesson.
3. **Read source-derived chapters selectively** — "Role & responsibilities" and lifecycle sections, skip the class-by-class file tables. 45 minutes with a question beats 3 hours of scrolling.

## Environment

- Java 21.0.13 + Maven 3.10 (verified installed on this machine)
- Reference Kafka 3.9.0 on **9093** — never 9092
- `castle` listens on **9092**
- Maven dependency policy: `kafka-clients:3.9.0` is **test scope only**. The broker itself must have zero Kafka dependencies or the exercise is void.

---

## Free resources

| Resource | Use |
|---|---|
| [Kafka Protocol Guide](https://kafka.apache.org/43/design/protocol/) | Per-API schemas, field by field, with version ranges |
| [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) | Record batch byte layout, CRC coverage, varints |
| [Message JSON schemas](https://github.com/apache/kafka/tree/trunk/clients/src/main/resources/common/message) | Source of truth: `validVersions`, `flexibleVersions` |
| [Kafka Internals](https://krivaltsevich.com/kafka-internals/) | Free, source-derived chapters (see per-day refs) |
| [Kafka 3.9.0 binary](https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz) | Test harness: console producer/consumer, `kafka-dump-log`, perf tools |
| [Kafka paper (2011)](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf) | Design rationale |
| [The Log — Kreps](https://web.archive.org/web/20140317082022/http:/engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) | Why the log is the primitive |
| [OSTEP — File Journaling](https://pages.cs.wisc.edu/~remzi/OSTEP/file-journaling.pdf) | Crash consistency, fsync |
| [sendfile(2)](https://man7.org/linux/man-pages/man2/sendfile.2.html) | Zero-copy |
| [tc netem](https://man7.org/linux/man-pages/man8/tc-netem.8.html) | Fault injection |

### Protocol guide section anchors (verified)

[`#common-request-and-response-structure`](https://kafka.apache.org/43/design/protocol/#common-request-and-response-structure) · [`#api-keys`](https://kafka.apache.org/43/design/protocol/#api-keys) · [`#the-messages`](https://kafka.apache.org/43/design/protocol/#the-messages) · [`#compatibility`](https://kafka.apache.org/43/design/protocol/#compatibility) · [`#error-codes`](https://kafka.apache.org/43/design/protocol/#error-codes) · [`#batching`](https://kafka.apache.org/43/design/protocol/#batching)

### Config references (verified)

[broker](https://kafka.apache.org/43/configuration/broker-configs/) · [topic](https://kafka.apache.org/43/configuration/topic-configs/) · [producer](https://kafka.apache.org/43/configuration/producer-configs/) · [consumer](https://kafka.apache.org/43/configuration/consumer-configs/) · [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) · [quickstart](https://kafka.apache.org/43/getting-started/quickstart/)

### Real Kafka source — read when a chapter isn't concrete enough

| Topic | File |
|---|---|
| Negotiation fallback | [`NetworkClient.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java) — `handleApiVersionsResponse` |
| API key registry | [`ApiKeys.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/protocol/ApiKeys.java) |
| Error codes | [`Errors.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java) |
| Batch format | [`DefaultRecordBatch.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java) |
| Segment | [`LogSegment.java`](https://github.com/apache/kafka/blob/3.9/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java) |
| Offset index | [`OffsetIndex.java`](https://github.com/apache/kafka/blob/3.9/storage/src/main/java/org/apache/kafka/storage/internals/log/OffsetIndex.java) |
| Log + recovery | [`UnifiedLog.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/log/UnifiedLog.scala) |
| Request dispatch | [`KafkaApis.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/server/KafkaApis.scala) |
| Replication | [`ReplicaManager.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/server/ReplicaManager.scala) |
| Group coordinator | [`GroupMetadataManager.java`](https://github.com/apache/kafka/blob/3.9/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java) |
| Producer batching | [`Sender.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) |

### Version caps — advertise only these

The client uses `min(its max, your advertised max)` per API. Staying below each API's flexible threshold keeps the entire protocol layer in the simple fixed-width encoding.

| API | Key | Advertise | Flexible from | Schema |
|---|---|---|---|---|
| ApiVersions | 18 | 0–2 | v3 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ApiVersionsRequest.json) |
| Metadata | 3 | 0–8 | v9 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/MetadataRequest.json) |
| Produce | 0 | 3–8 | v9 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ProduceRequest.json) |
| Fetch | 1 | 4–11 | v12 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FetchRequest.json) |
| ListOffsets | 2 | 1–5 | v6 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ListOffsetsRequest.json) |
| FindCoordinator | 10 | 0–2 | v3 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FindCoordinatorRequest.json) |
| JoinGroup | 11 | 0–5 | v6 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/JoinGroupRequest.json) |
| SyncGroup | 14 | 0–3 | v4 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/SyncGroupRequest.json) |
| Heartbeat | 12 | 0–3 | v4 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/HeartbeatRequest.json) |
| OffsetCommit | 8 | 2–7 | v8 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetCommitRequest.json) |
| OffsetFetch | 9 | 1–5 | v6 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetFetchRequest.json) |
| InitProducerId | 22 | 0–1 | v2 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/InitProducerIdRequest.json) |
| CreateTopics | 19 | 0–4 | v5 | [json](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/CreateTopicsRequest.json) |

### Negotiation traps (verified in client source)

- The modern client opens with **ApiVersions v4** (flexible header). Reply with a **v0-format response** carrying `UNSUPPORTED_VERSION` plus your `api_keys` list; the client reads your max and retries at v2.
- **ApiVersions responses always use response header v0**, even for v3+ requests. The one API that breaks its own rule.
- Since Kafka 3.0 the Java producer defaults `enable.idempotence=true` and calls **InitProducerId** on connect. An unsupported version is a **fatal** `UnsupportedVersionException` — the producer dies and the demo dies. Implement v0.
- **Compression is free**: batches are stored and returned as opaque bytes. Never decompress on the broker.
- `session_id = 0` in Fetch responses disables fetch sessions and forces a full fetch per poll. Correct, just less efficient.

---

# Week 1 · Tue 8 – Mon 14 Dec — Mental model and framing

Thesis: *the broker is a dumb append-only log plus a lookup table; all the intelligence lives in the client.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 8 | 1 | Read | Kafka paper §2–3 (~8 pages) → `docs/00-mental-model.md` | You can name the broker's 4 jobs from memory | [Kafka paper](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf) §2–3 |
| Wed 9 | 1 | Read | Kreps *The Log* + skim ch. 00 → finish the doc | You can explain why a log beats a queue in one paragraph | [Kreps, *The Log*](https://web.archive.org/web/20140317082022/http:/engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) + [ch. 00](https://krivaltsevich.com/kafka-internals/00-overview.html) |
| Thu 10 | 4 | Deep build | Install Kafka 3.9 on 9093 (1h) · produce/consume/dump a segment (1h) · read ch. 02 framing (45m) · frame decoder + hexdump logger (1h15) | `nc 127.0.0.1 9092` connects and you can name every field in the first 20 bytes | [ch. 02 framing](https://krivaltsevich.com/kafka-internals/02-wire-protocol.html) + [protocol `#common-request-and-response-structure`](https://kafka.apache.org/43/design/protocol/#common-request-and-response-structure) |
| Fri 11 | 2 | Build | Hand-drawn request header v1, then implement it — correlation id, client id, response header v0 | A raw request round-trips with the right correlation id | [protocol `#common-request-and-response-structure`](https://kafka.apache.org/43/design/protocol/#common-request-and-response-structure) |
| Sat 12 | 4 | Build | ApiVersions v0–2 + the `UNSUPPORTED_VERSION` fallback dance; debug against tcpdump on 9093 | Real client clears ApiVersions and proceeds to Metadata | [protocol `#api-keys`](https://kafka.apache.org/43/design/protocol/#api-keys) + [`NetworkClient.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java) |
| Sun 13 | 4 | Build + demo | Metadata v0–8 with brokers, cluster id, controller, partitions, leader, ISR, auto-create | `AdminClient.listTopics()` and `describeCluster()` succeed | [protocol `#the-messages`](https://kafka.apache.org/43/design/protocol/#the-messages) + [ch. 12](https://krivaltsevich.com/kafka-internals/12-metadata-propagation.html) |
| Mon 14 | 2 | Review | CreateTopics v0–4 + config map (1h) · write `docs/week1-review.md`, hit the checkpoint (1h) | `kafka-topics.sh --list` shows topics *you* created through its CLI | [topic configs](https://kafka.apache.org/43/configuration/topic-configs/) + [`CreateTopicsRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/CreateTopicsRequest.json) |

**Checkpoint 1 (14 Dec):** `kafka-topics.sh --list` against castle returns topics you created through *its* CLI.

---

# Week 2 · Tue 15 – Mon 21 Dec — Codec discipline and control plane

Thesis: *a binary protocol is only maintainable if every field's read and write live in exactly one place.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 15 | 1 | Read | Message schema README — how `validVersions` drives codegen → notes | You can say what each field in a schema entry means | [message schema README](https://github.com/apache/kafka/blob/trunk/clients/src/main/resources/common/message/README.md) |
| Wed 16 | 1 | Read + probe | [protocol `#compatibility`](https://kafka.apache.org/43/design/protocol/#compatibility) + diff two versions inside a schema | You can point at the exact field that appears at v7 | [`ProduceRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ProduceRequest.json) |
| Thu 17 | 4 | Deep build | Codec package: int8/16/32/64, string, nullable string, bytes, arrays + round-trip tests on fixtures from the real broker | Round-trip tests green | [ch. 06](https://krivaltsevich.com/kafka-internals/06-network-and-threading.html) skim for threading model |
| Fri 18 | 2 | Build | Version-aware decode/encode per request type | Same request parses correctly as v3 and as v8 | [`MetadataRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/MetadataRequest.json) · [`ProduceRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ProduceRequest.json) |
| Sat 19 | 4 | Build | Error code enum + response helpers (2h) · config loading from `server.properties` (2h) | Unknown API key returns `UNSUPPORTED_VERSION`, not a crash | [`Errors.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java) + [broker configs](https://kafka.apache.org/43/configuration/broker-configs/) |
| Sun 20 | 4 | Build + test | Virtual thread per connection, per-connection ordering, graceful shutdown, structured request logging | 50 concurrent clients; correlation ids never crossed; one log line per request | [JEP 444](https://openjdk.org/jeps/444) + [virtual threads guide](https://docs.oracle.com/en/java/javase/21/core/virtual-threads.html) |
| Mon 21 | 2 | Review | Integration harness: spin broker, run official client, assert (1h) · `docs/01-protocol-codec.md` (1h) | `mvn verify` boots castle, an official client talks to it, tests pass | [JUnit 5](https://junit.org/junit5/docs/current/user-guide/) + [ch. 17](https://krivaltsevich.com/kafka-internals/17-consumer-client.html) skim |

**Checkpoint 2 (21 Dec):** `mvn verify` green — boots castle, an official client talks to it, tests pass.

---

# Week 3 · Tue 22 – Mon 28 Dec — Record batch and the write path

Thesis: *the broker never decodes a record it stores — it validates the header and CRC, appends bytes, and indexes offsets.* (Fri 25 is Christmas — it's the short day, on purpose.)

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 22 | 1 | Read | [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) → start your own byte table in `docs/02-record-batch.md` | Your table has every header field with its width | [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) |
| Wed 23 | 1 | Read | [ch. 01 Record Format](https://krivaltsevich.com/kafka-internals/01-record-format.html) — varints, zigzag, inner records | You can decode a varint by hand on paper | [ch. 01](https://krivaltsevich.com/kafka-internals/01-record-format.html) + [Protobuf varint guide](https://protobuf.dev/programming-guides/encoding/) |
| Thu 24 | 4 | Deep build | Record batch v2 parser (2.5h) · varint codec + property-based fuzz tests (1.5h) | Parser prints key, value, timestamp from a real batch | [`DefaultRecordBatch.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java) |
| Fri 25 | 2 | Build (light) | CRC-32C validation via `java.util.zip.CRC32C`, reject with `CORRUPT_MESSAGE` | Flipping one byte fails validation with the right error code | [`CRC32C` javadoc](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/zip/CRC32C.html) |
| Sat 26 | 4 | Build | `LogSegment` append + base-offset assignment (2h) · sparse offset index + binary-search lookup (2h) | 1,000 appends give consecutive offsets; random fetch at offset 734 returns the right record | [ch. 03 index section](https://krivaltsevich.com/kafka-internals/03-storage-log-engine.html) + [`OffsetIndex.java`](https://github.com/apache/kafka/blob/3.9/storage/src/main/java/org/apache/kafka/storage/internals/log/OffsetIndex.java) |
| Sun 27 | 4 | Build + test | fsync policy, position tracking, segment rolling by size (2h) · crash test: `kill -9` mid-write, restart, recover (2h) | Restart after `kill -9`: no corruption, no phantom records | [OSTEP File Journaling](https://pages.cs.wisc.edu/~remzi/OSTEP/file-journaling.pdf) + [`LogSegment.java`](https://github.com/apache/kafka/blob/3.9/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java) |
| Mon 28 | 2 | Review | Truncate partial trailing batch on startup (1h) · `docs/03-write-path.md` (1h) | `kafka-dump-log.sh --print-data-log` parses your segment file | [`UnifiedLog.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/log/UnifiedLog.scala) `recoverLogs` |

**Checkpoint 3 (28 Dec):** `kafka-dump-log.sh --print-data-log` parses castle's segment file. Byte-level compatibility, proven by Kafka's own tool.

---

# Week 4 · Tue 29 Dec – Mon 4 Jan — Produce, Fetch, and the official client

Thesis: *interoperability is the product. Until the official client works, nothing else counts.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 29 | 1 | Read | [ch. 16 The Producer Client](https://krivaltsevich.com/kafka-internals/16-producer-client.html) — batching, acks, retries | You can explain why the client batches and what `linger.ms` trades | [ch. 16](https://krivaltsevich.com/kafka-internals/16-producer-client.html) + [producer configs](https://kafka.apache.org/43/configuration/producer-configs/) |
| Wed 30 | 1 | Read | [`InitProducerIdRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/InitProducerIdRequest.json) + [KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging) motivation | You can say why idempotence needs a producer id | [KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging) |
| Thu 31 | 4 | Deep build | Produce v3–8 with acks=0/1 · InitProducerId v0 (1h) · delayed-response mechanism so acks blocks on durability (2h) | `kafka-console-producer.sh` writes 1,000 messages; producer starts with idempotence on | [`Sender.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) |
| Fri 1 Jan | 2 | Build | Fetch v4–11, `session_id=0`, high watermark = LEO | `kafka-console-consumer.sh --offset 0` prints everything | [`FetchRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FetchRequest.json) |
| Sat 2 | 4 | Build | ListOffsets v1–5 earliest/latest (2h) · zero-copy fetch via `FileChannel.transferTo` (2h) | `--from-beginning` and default-latest both behave; measurable throughput gain | [ch. 09](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) + [`ListOffsetsRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ListOffsetsRequest.json) |
| Sun 3 | 4 | Integrate | 100k message produce→consume test, order verified; fix whatever the official client exposes | Test green end to end | [`sendfile(2)`](https://man7.org/linux/man-pages/man2/sendfile.2.html) + [`FileChannel` javadoc](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/channels/FileChannel.html) |
| Mon 4 | 2 | Review | `docs/04-read-path.md` (1h) · CI wiring so `mvn verify` runs on push (1h) | Green CI badge; this is your **earliest resume-ready date** | No new reading — write the week up from your notes |

**Checkpoint 4 (4 Jan):** official producer and consumer work end to end, 100k messages, order preserved. **Earliest resume-ready date.** If applications need to start early, start here.

---

# Week 5 · Tue 5 – Mon 11 Jan — Consumer groups I: the membership machine

Thesis: *the broker does not assign partitions. It runs a membership state machine and relays an opaque blob chosen by the client-side leader.* The chapter is split across both 1-hour days, on purpose — this is where people implement without understanding and then can't debug a rebalance.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 5 | 1 | Read | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) — "Role & responsibilities" + what the coordinator owns | You can name the 4 concerns a coordinator owns | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) part 1 |
| Wed 6 | 1 | Read + probe | ch. 13 classic-protocol lifecycle; run `kafka-console-consumer --group` on 9093 and watch JoinGroup | You can explain what a generation protects against, with a concrete failure if it didn't exist | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) part 2 + [Confluent consumer design](https://docs.confluent.io/kafka/design/consumer-design.html) |
| Thu 7 | 4 | Deep build | Draw the 5-request sequence + generation rules first (1h) · FindCoordinator v0–2 + group registry (1h) · JoinGroup v0–5 state machine (2h) | One consumer joins, gets a member id, generation 1, and the leader flag | [`FindCoordinatorRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FindCoordinatorRequest.json) + [`JoinGroupRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/JoinGroupRequest.json) |
| Fri 8 | 2 | Build | SyncGroup v0–3 relay — assignment is opaque bytes, pass them through untouched | Assignment reaches the member unchanged | [`SyncGroupRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/SyncGroupRequest.json) |
| Sat 9 | 4 | Build | Heartbeat v0–3 + LeaveGroup + session expiry (2.5h) · `kafka-consumer-groups.sh --describe` fields populated (1.5h) | Member survives one timeout; expiry detected; describe shows members, generation, assignment | [consumer configs](https://kafka.apache.org/43/configuration/consumer-configs/) + [`HeartbeatRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/HeartbeatRequest.json) |
| Sun 10 | 4 | Integrate | Two consumers, four partitions, kill one — watch reassignment; fix what breaks | Reassignment observed, no partition double-assigned | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) |
| Mon 11 | 2 | Review | `docs/05-rebalance.md` (1h) · buffer (1h) | You can narrate a rebalance end to end, unprompted | No new reading — write the week up from your notes |

**Checkpoint 5 (11 Jan):** one official consumer holds partitions and survives 60 seconds of polling without eviction.

---

# Week 6 · Tue 12 – Mon 18 Jan — Consumer groups II, and applications start

Applications begin **Fri 15 Jan**. From this week the application slot occupies part of Friday — it is a background process, not a phase.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 12 | 1 | Read | [`OffsetCommitRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetCommitRequest.json) + ch. 13 offset-management section | You can say where committed offsets live and why that matters | [`OffsetCommitRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetCommitRequest.json) |
| Wed 13 | 1 | Read | [KIP-429](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol) — eager vs cooperative, why eager hurts | You can explain the stop-the-world cost of eager rebalancing | [KIP-429](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol) |
| Thu 14 | 4 | Deep build | OffsetCommit v2–7 persisted to a `__consumer_offsets`-style log (2h) · OffsetFetch v1–5 (1h) · resume-after-restart test (1h) | Consumer resumes exactly where it stopped, across a broker restart | [`OffsetFetchRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetFetchRequest.json) + [consumer configs](https://kafka.apache.org/43/configuration/consumer-configs/) |
| **Fri 15** | 2 | **Applications + build** | **Applications begin: resume, LinkedIn, Wellfound, Internshala — 5 sent (1h)** · JUnit state-machine tests for join/leave/expire/rebalance (1h) | 5 applications sent and tracked; 6 transitions covered | — (applications day) |
| Sat 16 | 4 | Build + harden | Harden what the kill tests exposed · re-read the ch. 13 sections you couldn't explain out loud | Rebalance completes in under 3× session timeout | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) |
| Sun 17 | 4 | Demo | README v1: what it is, how to run, what works (2h) · **record the two-consumer demo video (2h)** | A stranger can run it from the README in 5 minutes; video exists while it's fresh | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) for the CLI in your README |
| Mon 18 | 2 | Review | Applications: 5 more (10 total) · `docs` update | 10 sent, tracked in a sheet | No new reading — write the week up from your notes |

**Checkpoint 6 (18 Jan):** two official consumers share partitions, survive one being killed, resume from committed offsets. **This is the demo that lands in interviews.**

---

# Week 7 · Tue 19 – Mon 25 Jan — Replication I: the multi-broker model

Thesis: *a follower is just a consumer with a broker id. Replication is the same Fetch API with `replica_id` set.*

**Scope decision, stated in the README:** no controller, no automatic leader election. Partition assignment comes from a static config file.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 19 | 1 | Read | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) part 1 — replication basics, follower fetches | You can explain why replicas never enter the consumer path | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) part 1 |
| Wed 20 | 1 | Read | ch. 08 part 2 — ISR and the high watermark; derive the HW rule on paper | You can state when HW advances and why consumers can't read past it | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) part 2 + [Kafka design doc](https://kafka.apache.org/43/design/design/) persistence section |
| Thu 21 | 4 | Deep build | Multi-broker process model: 3 brokers, own ports and log dirs (2h) · Metadata returns all brokers, per-partition leader and replica list (2h) | Three brokers run from one command; client discovers the leader per partition | [ch. 12](https://krivaltsevich.com/kafka-internals/12-metadata-propagation.html) + [`MetadataRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/MetadataRequest.json) |
| Fri 22 | 2 | Build | Follower fetcher thread per replica (replica_id set) | Follower appends what the leader has; offsets match | [ch. 09](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) + [`FetchRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FetchRequest.json) `ReplicaId` |
| Sat 23 | 4 | Build | ISR tracking by recency (`replica.lag.time.max.ms` equivalent); stopped follower drops out | A stopped follower leaves ISR within the window | [broker configs](https://kafka.apache.org/43/configuration/broker-configs/) |
| Sun 24 | 4 | Build | acks=all groundwork: hold the response until HW passes the record; verify with `kafka-log-dirs.sh` and `kafka-get-offsets.sh` | Both tools report sane values for all three brokers | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) |
| Mon 25 | 2 | Review | Applications: 8 (18 total) · `docs/06-replication.md` with the HW-vs-LEO diagram | Follower's LEO tracks the leader under load | No new reading — write the week up from your notes |

**Checkpoint 7 (25 Jan):** three brokers, one partition with two replicas, follower's LEO tracks the leader under load.

---

# Week 8 · Tue 26 Jan – Mon 1 Feb — Replication II: durability and failover

Thesis: *acks=all is a promise about the high watermark, and the high watermark is a promise about the ISR.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 26 | 1 | Read | [ch. 09](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) — leader epoch and truncation | You can explain why a rejoining follower must cut back | [ch. 09](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) |
| Wed 27 | 1 | Read | [`ReplicaManager.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/server/ReplicaManager.scala) — search `truncate`, `highWatermark` | You can point at where the real broker advances HW | [`ReplicaManager.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/server/ReplicaManager.scala) |
| Thu 28 | 4 | Deep build | Truncate-to-HW on follower rejoin + catch-up (2h) · min ISR enforcement returning `NOT_ENOUGH_REPLICAS` (2h) | Divergent tail truncates then catches up; ISR below threshold rejects writes | [topic configs](https://kafka.apache.org/43/configuration/topic-configs/) `min.insync.replicas` + [protocol `#error-codes`](https://kafka.apache.org/43/design/protocol/#error-codes) |
| Fri 29 | 2 | Build | Failover drill: kill the leader, promote a follower via config, restart | No acknowledged record lost | [Kafka design doc](https://kafka.apache.org/43/design/design/) replication failure cases |
| Sat 30 | 4 | Test | Fault injection with [`tc netem`](https://man7.org/linux/man-pages/man8/tc-netem.8.html): 200ms latency, 1% loss, follower killed mid-stream | All three behave per spec — no crash, no silent data loss | [`tc-netem(8)`](https://man7.org/linux/man-pages/man8/tc-netem.8.html) |
| Sun 31 | 4 | Integrate | Replica consistency check across brokers (`kafka-replica-verification.sh` or a script) + README replication section | Offsets and bytes identical across replicas | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) |
| Mon 1 Feb | 2 | Review | Applications: 8 (26 total) · doc the failover semantics honestly, including what *can* be lost | Unacknowledged tail loss is documented, not hidden | [ch. 09](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) · [Kafka design doc](https://kafka.apache.org/43/design/design/) |

**Checkpoint 8 (1 Feb):** kill the leader under acks=all load, promote, verify no acknowledged record is lost. The paragraph that makes this a distributed-systems project instead of a log implementation.

---

# Week 9 · Tue 2 – Mon 8 Feb — Evidence: numbers under failure

No new features. This week produces the graphs and tables for the README, and it's the week most people skip.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 2 | 1 | Watch | [Gil Tene, *How NOT to Measure Latency*](https://www.youtube.com/watch?v=lJ8ydIuPFeU) — first half, at 1.25× | You can explain why averages and "percentile of percentiles" lie | [Gil Tene](https://www.youtube.com/watch?v=lJ8ydIuPFeU) |
| Wed 3 | 1 | Watch | Second half — coordination omission, the trap in every failure graph | You can name the mistake before you make it | [Gil Tene](https://www.youtube.com/watch?v=lJ8ydIuPFeU) |
| Thu 4 | 4 | Build | Benchmark harness: 3 runs each, single broker and 3-broker (2h) · throughput table, 1 KB and 10 KB messages (2h) | Raw results committed as CSV; table has real numbers, no rounding up | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) `kafka-producer-perf-test.sh` flags |
| Fri 5 | 2 | Build | Latency table: p50/p99/p999 for acks=1 vs acks=all | The acks=all cost is quantified, not asserted | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) — `kafka-producer-perf-test.sh --producer-props` |
| Sat 6 | 4 | Build | **Failure curve:** p99 vs time while a follower dies at t=30s and returns at t=60s | One graph showing the stall and recovery — the most convincing artifact in the repo | [Gil Tene](https://www.youtube.com/watch?v=lJ8ydIuPFeU) — coordination-omission section (~10 min) |
| Sun 7 | 4 | Build | Dockerize: Dockerfile + compose with 3 brokers and a healthcheck | `docker compose up` gives a working cluster on a clean machine | [Dockerfile reference](https://docs.docker.com/reference/dockerfile/) + [Compose reference](https://docs.docker.com/reference/compose-file/) |
| Mon 8 | 2 | Review | README: coverage matrix, benchmark tables, failure graph, design decisions, limitations · applications: 10 (36 total) | Every claim has a number, a test, or a tool output behind it | No new reading (write from your own results) |

**Checkpoint 9 (8 Feb):** a stranger reads the README and believes the numbers, because every one has a command next to it.

---

# Week 10 · Tue 9 – Mon 15 Feb — Close out and switch modes

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 9 | 1 | Demo | Script and record the 3-minute demo: create topic, produce, consume, kill leader, recover | Under 3 min, no narration gaps | No new reading |
| Wed 10 | 1 | Docs | Architecture diagram: request path, write path, replication | Readable without the text | No new reading |
| Thu 11 | 4 | Test | Final chaos pass: unknown API version, oversized request, corrupt batch, partial write | Each has a defined response; nothing crashes | [protocol `#error-codes`](https://kafka.apache.org/43/design/protocol/#error-codes) |
| Fri 12 | 2 | Polish | Resume bullet with real numbers · GitHub description, topics, pinned repo | Bullet has the numbers in it | No new reading |
| Sat 13 | 4 | Rehearse | Explain rebalance, zero-copy, HW, acks=all out loud; three passes; write the answers down | You can do 90 seconds on each without notes | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — re-read before rehearsing |
| Sun 14 | 4 | Apply | Applications: 10 (46 total) · DSA prep 2h/day resumes here through April | — | No new reading |
| Mon 15 | 2 | Close | Tag `v1.0` · final read of `docs/` for anything you can't defend | Project closed; applications and interviews only from here | No new reading |

**Reading:** nothing new this week. If you re-read one thing, make it [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — it's what interviewers push hardest on.

---

## Hours

| Week | Tue 1 | Wed 1 | Thu 4 | Fri 2 | Sat 4 | Sun 4 | Mon 2 | Total |
|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 2 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 3 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 4 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 5 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 6 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 7 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 8 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 9 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| 10 | 1 | 1 | 4 | 2 | 4 | 4 | 2 | 18 |
| **Total** | **10** | **10** | **40** | **20** | **40** | **40** | **20** | **180** |

**Where the hours go:** ~25h reading (Tue/Wed plus Thursday openers), ~135h building and testing, ~20h docs and evidence. The two 1-hour days carry **all** the primary reading — that's what makes the 4-hour days pure implementation.

## Reading load at a glance

Every day's link is in its row above. This table is the same material grouped by source, for when you want to read a whole chapter in one sitting.

| Resource | When | Volume |
|---|---|---|
| [Kafka paper](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf) | W1 Tue | ~8 pages (§2–3) |
| [Kreps, *The Log*](https://web.archive.org/web/20140317082022/http:/engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) | W1 Wed | ~45 min |
| [Kafka Internals](https://krivaltsevich.com/kafka-internals/) ch. 00–04, 06–09, 12, 13, 16, 17 | W1–W8, Tue/Wed | ~14 chapters, read selectively |
| [Protocol Guide](https://kafka.apache.org/43/design/protocol/) anchors + 13 JSON schemas | W1–W8 | ~6 sections, 13 schemas |
| [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) | W3 Tue | ~20 min, twice |
| [OSTEP File Journaling](https://pages.cs.wisc.edu/~remzi/OSTEP/file-journaling.pdf) | W3 Sun | ~30 pages |
| [KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging) · [KIP-429](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol) | W4 Wed, W6 Wed | motivation sections only |
| [Gil Tene, *How NOT to Measure Latency*](https://www.youtube.com/watch?v=lJ8ydIuPFeU) | W9 Tue + Wed | ~50 min at 1.25× |

**Deliberately skipped:** [ch. 05](https://krivaltsevich.com/kafka-internals/05-tiered-storage.html) (tiered storage), [ch. 10](https://krivaltsevich.com/kafka-internals/10-kraft-consensus.html)–[11](https://krivaltsevich.com/kafka-internals/11-kraft-controller.html) (KRaft), [ch. 14](https://krivaltsevich.com/kafka-internals/14-transactions-eos.html) (transactions), [ch. 15](https://krivaltsevich.com/kafka-internals/15-share-groups.html) (share groups), [ch. 18](https://krivaltsevich.com/kafka-internals/18-security.html)–[21](https://krivaltsevich.com/kafka-internals/21-kafka-connect.html). All out of scope — reading them now spends hours on systems you aren't building.

---

## Checkpoints you can fail

| # | Date | Test | If you fail it |
|---|---|---|---|
| 1 | 14 Dec | `kafka-topics.sh --list` against castle | Stop. Do not start storage until this passes. |
| 2 | 21 Dec | `mvn verify` green with official client | Cut scope: drop CreateTopics, hardcode topics in config |
| 3 | 28 Dec | `kafka-dump-log.sh` parses your segments | Non-negotiable. Fix the format, not the plan. |
| 4 | 4 Jan | 100k produce→consume, order preserved | **Earliest resume-ready date.** Start applications here if needed. |
| 5 | 11 Jan | One consumer stable for 60s | Drop group support; ship produce+fetch and say so |
| 6 | 18 Jan | Two consumers share, one dies, both resume | Drop cooperative rebalancing; eager only |
| 7 | 25 Jan | Follower LEO tracks leader | Fall back to single broker + written replication design doc |
| 8 | 1 Feb | Leader killed under acks=all, no acknowledged loss | Same fallback. Honest and weaker, still fine. |
| 9 | 8 Feb | README numbers reproducible from committed commands | Re-run; if still not reproducible, publish what you have and say so |

## Cut order, decided in advance

1. Segment rolling by time (keep size only)
2. Cooperative rebalancing (eager only)
3. `kafka-replica-verification.sh` (use a script)
4. Docker healthcheck
5. Timestamp-based ListOffsets

**Never cut:** record batch decoding, official-client produce and fetch, one working consumer group, HW and ISR, crash recovery, the failure graph.

## Directory layout

```
castle/
├── PLAN.md                  this file
├── README.md                written in week 9, the actual product page
├── pom.xml
├── docs/
│   ├── 00-mental-model.md
│   ├── 01-protocol-codec.md
│   ├── 02-record-batch.md
│   ├── 03-write-path.md
│   ├── 04-read-path.md
│   ├── 05-rebalance.md
│   ├── 06-replication.md
│   └── week1-review.md
├── src/main/java/com/castle/
│   ├── protocol/            codec, request/response types, error codes
│   ├── network/             server socket, framing, connection handling
│   ├── storage/             LogSegment, index, recovery
│   ├── broker/              request handlers, metadata, group coordinator
│   └── replica/             follower fetcher, ISR, high watermark
└── src/test/java/com/castle/
    ├── protocol/            golden-byte fixtures from the real broker
    └── integration/         official-client end-to-end tests
```

## Resume bullet (fill in the numbers in week 9)

> **castle — Kafka-compatible replicated broker (Java 21, ~8k LOC)** — Implemented a Kafka broker from the wire protocol up: binary request/response codec across 13 APIs, append-only segmented log with CRC-32C validation, sparse offset index, and crash recovery; consumer-group coordinator with JoinGroup/SyncGroup/Heartbeat and persisted offsets; leader–follower replication using follower fetches, ISR tracking, and high-watermark-driven `acks=all`. Verified with the official `kafka-clients` 3.9 producer, consumer and admin tools, and with `kafka-dump-log` against its own segment files. Sustains X msg/sec at p99 Y ms; p99 degrades to Z ms and recovers within W s when a follower is killed mid-stream.

## Interview questions this earns you

Why the log is the primitive instead of a queue · why pull instead of push · what the broker actually does during a rebalance · why zero-copy works and what it avoids · what `acks=all` really promises · what happens between write and fsync · why the high watermark cannot advance independently of the ISR · why ApiVersions response headers violate the protocol's own rule.
