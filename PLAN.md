# castle — 10-week build plan

A Kafka-compatible, replicated message broker written from the wire protocol up in Java 21.

**Window:** Tue 8 Dec 2026 → **Sun 10 Jan 2027** (deadline compressed 25 Dec from Mon 15 Feb — every feature kept, more rows per night; see the "Compressed finish schedule" before Week 4)
**Applications start:** Fri 15 Jan 2027 (background process, not a phase)
**Total effort:** original ~180h across 10 weeks; since 24 Dec Dumbledore builds the rows and Tom explains — the week tables remain the scope authority
**Progress:** Week 1 done 18 Dec (Checkpoint 1). Week 2 + Week 3 done in the 24 Dec catch-up (Checkpoints 2 and 3 green). Week 4 Thu 31 Dec row (Produce) done 25 Dec. Next: the compressed schedule below.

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

**Updated 24 Dec 2026 — merged walkthrough + study schedule.** The operating model changed: **Dumbledore implements** the build items of each PLAN.md row (daily 21:00 cron, `dumbledore` profile) and **Tom runs the daily 20–30 min walkthrough** over the diff and the digest in `docs/daily/YYYY-MM-DD.md`. Adhiraj no longer writes or studies the castle code; the row's *Work* and *Done when* columns are Dumbledore's queue, the reading/study items are dropped, and Adhiraj's hours go to CS:APP + Rust. The day budgets are unchanged (18 h/week, Tue→Mon weeks):

| Day | Budget | Tom walkthrough | CS:APP | TRPL | rustlings | Lab / project |
|---|---|---|---|---|---|---|
| **Mon** | **2h** | 20m | 1h40 | — | — | — |
| **Tue** | **1h** | 20m | 40m | — | — | — |
| **Wed** | **1h** | 20m | 40m | — | — | — |
| **Thu** | **4h** | 30m | 2h | — | — | 1h30 |
| **Fri** | **2h** | 20m | — | 50m | 50m | — |
| **Sat** | **4h** | 30m | — | 1h | 1h | 1h30 |
| **Sun** | **4h** | 30m | — | 1h | 1h | 1h30 |
| **Total** | **18h** | **2h50m** | **5h** | **2h50m** | **2h50m** | **4h30m** |

**One subject a day; same weekly totals.** Mon–Thu are CS:APP days; Fri–Sun are Rust days (TRPL + rustlings). No day mixes the two, and the weekly totals are unchanged: CS:APP 5h, TRPL 2h50m, rustlings 2h50m, lab 4h30m, walkthrough 2h50m = 18h. The lab block belongs to the day's subject: Thu is the CS:APP lab (ported to Rust — Data Lab once ch. 2–3 is done, then Malloc Lab for `unsafe`, Shell Lab for processes/signals); Sat/Sun are Rust project time (the TRPL projects first — guessing game, minigrep).

**Order inside a day:** walkthrough first (digest + diff, then questions), then the day's single subject, then the lab block on Thu/Sat/Sun.

**Castle queue (Dumbledore's side):** the deadline was compressed to **Sun 10 Jan 2027** on 25 Dec — see the **Compressed finish schedule** before Week 4. Dumbledore works the rows listed for each night there (two a night, three on Sat 9 Jan; no feature cut); reading-only rows and career items (Applications, DSA prep) are skipped. Dumbledore does not commit — Bellatrix re-runs `mvn verify` at 23:30 and, on approval, commits and pushes to `origin master`.

### When a day collapses

It will. The rule is: **shrink, don't shift.** If a day disappears, drop that day's lowest-priority block — the lab block goes first, then the CS:APP hour — never push work forward. The walkthrough and rustlings are the last to go.

---

## Three ground rules

1. **Every study block ends in `docs/`** — a paragraph plus a diagram. Six files total; they become the README's design chapter.
2. **Predict, then verify.** Write the byte layout on paper before implementing it, then diff against bytes captured from the real broker on **9093**. Every mismatch is the lesson. When you test yourself in a harness, that's *build* time, not reading time — budget it in the build column, and expect a dense paper to cost 2–3 hours that way.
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
| Tue 8 | 1 | Notes | Finish `docs/00-mental-model.md` from the paper notes you already made — the broker's 4 jobs in your own words | A stranger could read the doc and understand what the broker does | [Kafka paper](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf) §2–3 — already read, just write it up |
| Wed 9 | 1 | Read + probe | Kreps *The Log* — first half (~40 min), stop at "Logs in distributed systems"; 15 min noting where a queue would break | You can explain why a log beats a queue in one paragraph | [Kreps, *The Log*](https://web.archive.org/web/20140317082022/http:/engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) — first half only |
| Thu 10 | 4 | Read + deep build | Read: Kreps second half (45m) + ch. 02 framing (45m). Build: install Kafka 3.9 on 9093, produce/consume/dump a segment (1h), frame decoder + hexdump logger (1h30) | `nc 127.0.0.1 9092` connects and you can name every field in the first 20 bytes | [Kreps, *The Log*](https://web.archive.org/web/20140317082022/http:/engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) (2nd half) + [ch. 02 Wire Protocol](https://krivaltsevich.com/kafka-internals/02-wire-protocol.html) |
| Fri 11 | 2 | Build | Implement request header v1 (correlation id, client id) + response header v0; 30 min reading first | A raw request round-trips with the right correlation id | [protocol `#common-request-and-response-structure`](https://kafka.apache.org/43/design/protocol/#common-request-and-response-structure) |
| Sat 12 | 4 | Read + build | Read: `#api-keys` (30m) + `NetworkClient` fallback (15m). Build: ApiVersions v0–2 + the `UNSUPPORTED_VERSION` dance, debug against tcpdump on 9093 | Real client clears ApiVersions and proceeds to Metadata | [protocol `#api-keys`](https://kafka.apache.org/43/design/protocol/#api-keys) + [`NetworkClient.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java) |
| Sun 13 | 4 | Read + build | Read: `#the-messages` Metadata section (30m) + ch. 12 (40m). Build: Metadata v0–8 — brokers, cluster id, controller, partitions, leader, ISR, auto-create | `AdminClient.listTopics()` and `describeCluster()` succeed | [protocol `#the-messages`](https://kafka.apache.org/43/design/protocol/#the-messages) + [ch. 12](https://krivaltsevich.com/kafka-internals/12-metadata-propagation.html) |
| Mon 14 | 2 | Build + review | CreateTopics v0–4 + config map (1h); write `docs/week1-review.md`, hit the checkpoint, 20m of topic-config reading first | `kafka-topics.sh --list` shows topics *you* created through its CLI | [topic configs](https://kafka.apache.org/43/configuration/topic-configs/) + [`CreateTopicsRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/CreateTopicsRequest.json) |

**Checkpoint 1 (14 Dec):** `kafka-topics.sh --list` against castle returns topics you created through *its* CLI.

---

# Week 2 · Tue 15 – Mon 21 Dec — Codec discipline and control plane

Thesis: *a binary protocol is only maintainable if every field's read and write live in exactly one place.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 15 | 1 | Read | Message schema README — the `validVersions` / `flexibleVersions` fields — then skim one schema file alongside it | You can say what each field in a schema entry means | [message schema README](https://github.com/apache/kafka/blob/trunk/clients/src/main/resources/common/message/README.md) |
| Wed 16 | 1 | Read + probe | `#compatibility` (25m), then 15m finding the exact field in `ProduceRequest.json` that only exists from v7 | You can point at the field that appears at v7 and say why | [protocol `#compatibility`](https://kafka.apache.org/43/design/protocol/#compatibility) + [`ProduceRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ProduceRequest.json) |
| Thu 17 | 4 | Read + deep build | Read: `ProduceRequest.json` walked version by version (45m). Build: codec package — int8/16/32/64, string, nullable string, bytes, arrays, round-trip tests on fixtures from the real broker | Round-trip tests green on captured fixtures | [`ProduceRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ProduceRequest.json) |
| Fri 18 | 2 | Build | Version-aware decode/encode per request type; compare against `MetadataRequest.json` as the second shape (30m) | Same request parses correctly as v3 and as v8 | [`MetadataRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/MetadataRequest.json) |
| Sat 19 | 4 | Read + build | Read: `Errors.java` retriable flag (30m) + broker configs (30m). Build: error code enum + response helpers; config loading from `server.properties` | Unknown API key returns `UNSUPPORTED_VERSION`, not a crash | [`Errors.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java) + [broker configs](https://kafka.apache.org/43/configuration/broker-configs/) |
| Sun 20 | 4 | Read + build | Read: JEP 444 + virtual threads guide (1h). Build: virtual thread per connection, per-connection ordering, graceful shutdown, structured request logging | 50 concurrent clients; correlation ids never crossed; one log line per request | [JEP 444](https://openjdk.org/jeps/444) + [virtual threads guide](https://docs.oracle.com/en/java/javase/21/core/virtual-threads.html) |
| Mon 21 | 2 | Build + review | Integration harness: spin broker, run official client, assert (1h); `docs/01-protocol-codec.md` (1h); 25m JUnit skim first | `mvn verify` boots castle, an official client talks to it, tests pass | [JUnit 5](https://junit.org/junit5/docs/current/user-guide/) |

**Checkpoint 2 (21 Dec → met 24 Dec):** `mvn verify` green — boots castle, an official client talks to it, tests pass.

---

# Week 3 · Tue 22 – Mon 28 Dec — Record batch and the write path

Thesis: *the broker never decodes a record it stores — it validates the header and CRC, appends bytes, and indexes offsets.* (Fri 25 is Christmas — it's the short day, on purpose.)

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 22 | 1 | Read | Message Format v2 — the fixed header section only (45m), then start your byte table in `docs/02-record-batch.md` | Your table has every header field with its width | [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) — header section only |
| Wed 23 | 1 | Read + probe | ch. 01 inner-record + varint sections (45m); 15m hexdumping a real batch from 9093 to check your table | Your byte table matches a real batch, field for field | [ch. 01 Record Format](https://krivaltsevich.com/kafka-internals/01-record-format.html) — inner records only |
| Thu 24 | 4 | Read + deep build | Read: Protobuf varint/zigzag (30m). Build: record batch v2 parser (2h); varint codec + property-based fuzz tests (1h30) | Parser prints key, value, timestamp from a real batch | [Protobuf varint guide](https://protobuf.dev/programming-guides/encoding/) + [`DefaultRecordBatch.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java) |
| Fri 25 | 2 | Build (light) | CRC-32C validation via `java.util.zip.CRC32C`, reject with `CORRUPT_MESSAGE`; 20m on the CRC scope paragraph first | Flipping one byte fails validation with the right error code | [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) — CRC paragraph + [`CRC32C` javadoc](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/zip/CRC32C.html) |
| Sat 26 | 4 | Read + build | Read: `LogSegment.java` append path (30m). Build: `LogSegment` append + base-offset assignment (2h); sparse offset index + binary search (1h30) | 1,000 appends give consecutive offsets; random fetch at offset 734 returns the right record | [ch. 03 index section](https://krivaltsevich.com/kafka-internals/03-storage-log-engine.html) + [`LogSegment.java`](https://github.com/apache/kafka/blob/3.9/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java) |
| Sun 27 | 4 | Read + build | Read: OSTEP File Journaling (1h). Build: fsync policy, position tracking, segment rolling by size (1h30); crash test — `kill -9` mid-write, restart, recover (1h30) | Restart after `kill -9`: no corruption, no phantom records | [OSTEP File Journaling](https://pages.cs.wisc.edu/~remzi/OSTEP/file-journaling.pdf) |
| Mon 28 | 2 | Build + review | Truncate partial trailing batch on startup (1h); `docs/03-write-path.md` (1h); 30m UnifiedLog `recoverLogs` first | `kafka-dump-log.sh --print-data-log` parses your segment file | [`UnifiedLog.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/log/UnifiedLog.scala) |

**Checkpoint 3 (28 Dec → met 24 Dec):** `kafka-dump-log.sh --print-data-log` parses castle's segment file. Byte-level compatibility, proven by Kafka's own tool.

---

## Compressed finish schedule (26 Dec 2026 → 10 Jan 2027)

**Deadline moved in on 25 Dec: finish Sun 10 Jan 2027.** No feature is cut — every build row from Week 4 to Week 10 is kept and packed into the 16 nights from Sat 26 Dec to Sun 10 Jan: two rows a night, three on Sat 9 Jan. The week tables below remain the scope authority for what each row is; the `Day` column keeps the original plan date as the row's **name** (not a date), and **this table is the calendar**. Dumbledore builds the rows in this order each 21:00 night.

| Night | Rows (PLAN row names) | Checkpoint |
|---|---|---|
| Sat 26 Dec | W4 **Fri 1 Jan** (Fetch v4–11) · W4 **Sat 2 Jan** (ListOffsets + zero-copy) | |
| Sun 27 Dec | W4 **Sun 3 Jan** (100k produce→consume) · W4 **Mon 4 Jan** (docs/04-read-path + CI) | **Checkpoint 4** |
| Mon 28 Dec | W5 **Thu 7 Jan** (FindCoordinator + JoinGroup) · W5 **Fri 8 Jan** (SyncGroup) | |
| Tue 29 Dec | W5 **Sat 9 Jan** (Heartbeat, LeaveGroup, expiry) · W5 **Sun 10 Jan** (two consumers, kill one) | **Checkpoint 5** |
| Wed 30 Dec | W5 **Mon 11 Jan** (docs/05-rebalance) · W6 **Thu 14 Jan** (OffsetCommit + OffsetFetch) | |
| Thu 31 Dec | W6 **Fri 15 Jan** (JUnit state-machine tests) · W6 **Sat 16 Jan** (harden) | **Checkpoint 6** |
| Fri 1 Jan | W6 **Sun 17 Jan** (README v1) · W6 **Mon 18 Jan** (docs update) | |
| Sat 2 Jan | W7 **Thu 21 Jan** (multi-broker + Metadata) · W7 **Fri 22 Jan** (follower fetcher) | |
| Sun 3 Jan | W7 **Sat 23 Jan** (ISR tracking) · W7 **Sun 24 Jan** (acks=all groundwork) | **Checkpoint 7** |
| Mon 4 Jan | W7 **Mon 25 Jan** (docs/06-replication) · W8 **Thu 28 Jan** (truncate-to-HW + min ISR) | |
| Tue 5 Jan | W8 **Fri 29 Jan** (failover drill) · W8 **Sat 30 Jan** (fault injection) | **Checkpoint 8** |
| Wed 6 Jan | W8 **Sun 31 Jan** (replica check + README replication) · W8 **Mon 1 Feb** (failover semantics doc) | |
| Thu 7 Jan | W9 **Thu 4 Feb** (benchmark harness) · W9 **Fri 5 Feb** (latency table) | |
| Fri 8 Jan | W9 **Sat 6 Feb** (failure curve) · W9 **Sun 7 Feb** (Dockerize) | |
| Sat 9 Jan | W9 **Mon 8 Feb** (README numbers) · W10 **Wed 10 Feb** (architecture diagram) · W10 **Thu 11 Feb** (final chaos pass) | **Checkpoint 9** |
| Sun 10 Jan | W10 **Fri 12 Feb** (resume bullet + GitHub meta) · W10 **Mon 15 Feb** (tag v1.0) | **Done** |

**Not in Dumbledore's night queue (Adhiraj's own):** the 3-minute demo recording (W10 Tue 9), the interview rehearsal (W10 Sat 13), and every applications / DSA item (in W6 Fri 15, W6 Mon 18, W7 Mon 25, W8 Mon 1 Feb, W9 Mon 8, W10 Sun 14). The two-consumer demo video mentioned in W6 Sun 17 is yours too — Dumbledore writes the README.

**Daily publish:** Dumbledore builds 21:00 → Bellatrix reviews and re-runs `mvn verify` at 23:30 → on approval she commits and pushes to `origin master`.

---

# Week 4 — Produce, Fetch, and the official client

Thesis: *interoperability is the product. Until the official client works, nothing else counts.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 29 | 1 | Read | ch. 16 producer client — what `KafkaProducer` does before it talks to the broker (45m), notes on batching and `linger.ms` | You can explain why the client batches | [ch. 16 The Producer Client](https://krivaltsevich.com/kafka-internals/16-producer-client.html) — accumulator section |
| Wed 30 | 1 | Read + probe | `InitProducerIdRequest.json` (25m) + KIP-98 motivation (25m); 10m watching init on 9093 | You can say why idempotence needs a producer id | [`InitProducerIdRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/InitProducerIdRequest.json) + [KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging) |
| Thu 31 | 4 | Read + deep build | Read: `Sender.java` (30m). Build: Produce v3–8 with acks=0/1 (1h30); InitProducerId v0 (1h); delayed-response mechanism so acks blocks on durability (1h) | `kafka-console-producer.sh` writes 1,000 messages; producer starts with idempotence on | [`Sender.java`](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) + [producer configs](https://kafka.apache.org/43/configuration/producer-configs/) |
| Fri 1 Jan | 2 | Build | Fetch v4–11 — `session_id=0`, high watermark = LEO; 30m on `FetchRequest.json` fields first | `kafka-console-consumer.sh --offset 0` prints everything | [`FetchRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FetchRequest.json) |
| Sat 2 | 4 | Read + build | Read: ch. 09 fetch path (45m). Build: ListOffsets v1–5 earliest/latest (1h30); zero-copy fetch via `FileChannel.transferTo` (1h45) | `--from-beginning` and default-latest both behave; measurable throughput gain | [ch. 09 Fetch Path](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) + [`ListOffsetsRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/ListOffsetsRequest.json) + [`sendfile(2)`](https://man7.org/linux/man-pages/man2/sendfile.2.html) |
| Sun 3 | 4 | Integrate | 100k message produce→consume test, order verified; fix whatever the official client exposes. No new reading | Test green end to end | No new reading — the client is the oracle |
| Mon 4 | 2 | Build + review | `docs/04-read-path.md` (1h); CI wiring so `mvn verify` runs on push (1h) | Green CI badge; this is your **earliest resume-ready date** | No new reading — write up your own results |

**Checkpoint 4 (27 Dec):** official producer and consumer work end to end, 100k messages, order preserved. **Earliest resume-ready date.** If applications need to start early, start here.

---

# Week 5 — Consumer groups I: the membership machine

Thesis: *the broker does not assign partitions. It runs a membership state machine and relays an opaque blob chosen by the client-side leader.* The chapter is split across both 1-hour days, on purpose — this is where people implement without understanding and then can't debug a rebalance.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 5 | 1 | Read | ch. 13 — "Role & responsibilities" + what the coordinator owns (45m), notes only | You can name the 4 concerns a coordinator owns | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) — role section only |
| Wed 6 | 1 | Probe | Watch a real rebalance: run `kafka-consumer-consumer --group` against 9093 twice and read the JoinGroup in the debug log (45m), then re-read your Tuesday notes (15m) | You can describe what you saw in the log, in order | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) |
| Thu 7 | 4 | Read + deep build | Read: ch. 13 classic-protocol lifecycle (45m) + `FindCoordinatorRequest.json` (15m). Build: draw the 5-request sequence (45m); FindCoordinator v0–2 + group registry (1h); JoinGroup v0–5 state machine (1h15) | One consumer joins, gets a member id, generation 1, and the leader flag | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) — classic lifecycle + [`FindCoordinatorRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FindCoordinatorRequest.json) + [`JoinGroupRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/JoinGroupRequest.json) |
| Fri 8 | 2 | Build | SyncGroup v0–3 relay — assignment is opaque bytes, pass them through untouched; 20m on the schema | Assignment reaches the member unchanged | [`SyncGroupRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/SyncGroupRequest.json) |
| Sat 9 | 4 | Read + build | Read: ch. 13 rebalance-protocols section (30m) + consumer configs (30m). Build: Heartbeat v0–3, LeaveGroup, session expiry; `kafka-consumer-groups.sh --describe` populated | Member survives one timeout; expiry detected; describe shows members, generation, assignment | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) — rebalance protocols + [consumer configs](https://kafka.apache.org/43/configuration/consumer-configs/) |
| Sun 10 | 4 | Integrate | Two consumers, four partitions, kill one — watch reassignment and fix what breaks. No new reading | Reassignment observed, no partition double-assigned | No new reading — read your own broker's log |
| Mon 11 | 2 | Review | `docs/05-rebalance.md` (1h); buffer (1h) — narrate a rebalance end to end, unprompted | You can narrate a rebalance end to end | No new reading — write the week up from your notes |

**Checkpoint 5 (29 Dec):** one official consumer holds partitions and survives 60 seconds of polling without eviction.

---

# Week 6 — Consumer groups II, and applications start

Applications begin **Fri 15 Jan**. From this week the application slot occupies part of Friday — it is a background process, not a phase.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 12 | 1 | Read | `OffsetCommitRequest.json` (30m) + ch. 13 offset-management section (30m) | You can say where committed offsets live and why that matters | [`OffsetCommitRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetCommitRequest.json) + [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) — offset management |
| Wed 13 | 1 | Read + probe | KIP-429 problem statement and "why eager hurts" (45m); 15m watching an eager rebalance on 9093 | You can explain the stop-the-world cost of eager rebalancing | [KIP-429](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol) |
| Thu 14 | 4 | Read + deep build | Read: consumer configs for auto-commit (30m). Build: OffsetCommit v2–7 persisted to a `__consumer_offsets`-style log (2h); OffsetFetch v1–5 (1h); resume-after-restart test (30m) | Consumer resumes where it stopped across a broker restart | [`OffsetFetchRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/OffsetFetchRequest.json) + [consumer configs](https://kafka.apache.org/43/configuration/consumer-configs/) |
| **Fri 15** | 2 | Applications + build | **Applications begin: 5 sent (1h)** · JUnit state-machine tests for join/leave/expire/rebalance (1h) | 5 applications tracked; 6 transitions covered | — (applications day) |
| Sat 16 | 4 | Read + build | Read: re-read the ch. 13 sections you couldn't explain out loud (45m). Build: harden what the kill tests exposed (3h15) | Rebalance completes in under 3× session timeout | [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) |
| Sun 17 | 4 | Demo | README v1: what it is, how to run, what works (2h) · **record the two-consumer demo video (2h)**. No new reading | Runable from the README in 5 minutes; video exists | No new reading |
| Mon 18 | 2 | Review | Applications: 5 more (10 total) · `docs` update. No new reading | 10 sent, tracked in a sheet | No new reading |

**Checkpoint 6 (31 Dec):** two official consumers share partitions, survive one being killed, resume from committed offsets. **This is the demo that lands in interviews.**

---

# Week 7 — Replication I: the multi-broker model

Thesis: *a follower is just a consumer with a broker id. Replication is the same Fetch API with `replica_id` set.*

**Scope decision, stated in the README:** no controller, no automatic leader election. Partition assignment comes from a static config file.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 19 | 1 | Read | ch. 08 — replication basics and follower fetches (45m), notes on why replicas never enter the consumer path | You can explain why a replica is not a consumer | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — follower fetch section |
| Wed 20 | 1 | Read + probe | ch. 08 — ISR section (45m); 15m looking at `kafka-log-dirs.sh` output on a real 3-broker setup | You can define ISR membership in one sentence | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — ISR section |
| Thu 21 | 4 | Read + deep build | Read: ch. 08 high-watermark rule (45m) + design doc persistence (15m). Build: multi-broker process model (3 brokers, own ports and log dirs) (2h); Metadata returns all brokers, leader and replica list (1h) | Three brokers run from one command; client discovers the leader per partition | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — high watermark + [Kafka design doc](https://kafka.apache.org/43/design/design/) |
| Fri 22 | 2 | Build | Follower fetcher thread per replica (`replica_id` set); 20m on the `ReplicaId` field | Follower appends what the leader has; offsets match | [`FetchRequest.json`](https://github.com/apache/kafka/blob/3.9/clients/src/main/resources/common/message/FetchRequest.json) |
| Sat 23 | 4 | Read + build | Read: broker configs for replica lag (30m). Build: ISR tracking by recency (`replica.lag.time.max.ms` equivalent); stopped follower drops out | A stopped follower leaves ISR within the window | [broker configs](https://kafka.apache.org/43/configuration/broker-configs/) |
| Sun 24 | 4 | Build | acks=all groundwork: hold the response until HW passes the record; verify with `kafka-log-dirs.sh` and `kafka-get-offsets.sh`. No new reading | Both tools report sane values for all three brokers | No new reading |
| Mon 25 | 2 | Review | Applications: 8 (18 total) · `docs/06-replication.md` with the HW-vs-LEO diagram | The HW-vs-LEO diagram is correct and drawn from memory | No new reading |

**Checkpoint 7 (3 Jan):** three brokers, one partition with two replicas, follower's LEO tracks the leader under load.

---

# Week 8 — Replication II: durability and failover

Thesis: *acks=all is a promise about the high watermark, and the high watermark is a promise about the ISR.*

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 26 | 1 | Read | ch. 09 — leader epoch and truncation (45m) | You can explain why a rejoining follower must cut back | [ch. 09 Fetch Path](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) — truncation section |
| Wed 27 | 1 | Read + probe | `ReplicaManager.scala` — search `truncate` and `highWatermark` (40m); 15m notes on what the real broker does | You can point at where the real broker advances HW | [`ReplicaManager.scala`](https://github.com/apache/kafka/blob/3.9/core/src/main/scala/kafka/server/ReplicaManager.scala) |
| Thu 28 | 4 | Read + deep build | Read: error codes for `NOT_ENOUGH_REPLICAS` (30m). Build: truncate-to-HW on follower rejoin + catch-up (1h45); min ISR enforcement (1h45) | Divergent tail truncates then catches up; ISR below threshold rejects writes | [protocol `#error-codes`](https://kafka.apache.org/43/design/protocol/#error-codes) |
| Fri 29 | 2 | Build | Failover drill: kill the leader, promote a follower via config, restart. 30m on the design doc's replication failure cases first | No acknowledged record lost | [Kafka design doc](https://kafka.apache.org/43/design/design/) — replication failure cases |
| Sat 30 | 4 | Read + build | Read: `tc-netem(8)` (30m). Build: fault injection — 200ms latency, 1% loss, follower killed mid-stream | All three behave per spec — no crash, no silent data loss | [`tc-netem(8)`](https://man7.org/linux/man-pages/man8/tc-netem.8.html) |
| Sun 31 | 4 | Integrate | Replica consistency check across brokers (`kafka-replica-verification.sh` or a script) + README replication section. No new reading | Offsets and bytes identical across replicas | No new reading |
| Mon 1 Feb | 2 | Review | Applications: 8 (26 total) · doc the failover semantics honestly, including what *can* be lost | Unacknowledged tail loss is documented, not hidden | No new reading |

**Checkpoint 8 (5 Jan):** kill the leader under acks=all load, promote, verify no acknowledged record is lost. The paragraph that makes this a distributed-systems project instead of a log implementation.

---

# Week 9 — Evidence: numbers under failure

No new features. This week produces the graphs and tables for the README, and it's the week most people skip.

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 2 | 1 | Watch | Gil Tene, *How NOT to Measure Latency* — first half, at 1.25× (50m) | You can explain why averages and "percentile of percentiles" lie | [Gil Tene](https://www.youtube.com/watch?v=lJ8ydIuPFeU) — first half |
| Wed 3 | 1 | Watch | Second half — coordination omission, the trap in every failure graph (50m) | You can name the mistake before you make it | [Gil Tene](https://www.youtube.com/watch?v=lJ8ydIuPFeU) — second half |
| Thu 4 | 4 | Build | Benchmark harness: 3 runs each, single broker and 3-broker (2h); throughput table at 1 KB and 10 KB messages (2h). No new reading | Raw results committed as CSV; table has real numbers | No new reading |
| Fri 5 | 2 | Build | Latency table: p50/p99/p999 for acks=1 vs acks=all; 20m on the perf-test flags | The acks=all cost is quantified, not asserted | [basic operations](https://kafka.apache.org/43/operations/basic-kafka-operations/) — `kafka-producer-perf-test.sh --producer-props` |
| Sat 6 | 4 | Build | **Failure curve:** p99 vs time while a follower dies at t=30s and returns at t=60s. 30m rewatched coordination-omission section first | One graph showing the stall and recovery | [Gil Tene](https://www.youtube.com/watch?v=lJ8ydIuPFeU) — coordination-omission section |
| Sun 7 | 4 | Build | Dockerize: Dockerfile + compose with 3 brokers and a healthcheck; 30m on the references | `docker compose up` gives a working cluster on a clean machine | [Dockerfile reference](https://docs.docker.com/reference/dockerfile/) + [Compose reference](https://docs.docker.com/reference/compose-file/) |
| Mon 8 | 2 | Review | README: coverage matrix, benchmark tables, failure graph, design decisions, limitations · applications: 10 (36 total) | Every claim has a number, a test, or a tool output behind it | No new reading — write from your own results |

**Checkpoint 9 (9 Jan):** a stranger reads the README and believes the numbers, because every one has a command next to it.

---

# Week 10 — Close out and switch modes

| Day | Hrs | Job | Work | Done when | Learning resources |
|---|---|---|---|---|---|
| Tue 9 | 1 | Demo | Script and record the 3-minute demo: create topic, produce, consume, kill leader, recover. No new reading | Under 3 min, no narration gaps | No new reading |
| Wed 10 | 1 | Docs | Architecture diagram: request path, write path, replication. No new reading | Readable without the text | No new reading |
| Thu 11 | 4 | Test | Final chaos pass: unknown API version, oversized request, corrupt batch, partial write; 30m on error codes first | Each has a defined response; nothing crashes | [protocol `#error-codes`](https://kafka.apache.org/43/design/protocol/#error-codes) |
| Fri 12 | 2 | Polish | Resume bullet with real numbers · GitHub description, topics, pinned repo. No new reading | Bullet has the numbers in it | No new reading |
| Sat 13 | 4 | Rehearse | Explain rebalance, zero-copy, HW, acks=all out loud, three passes; 45m re-reading ch. 08 first | You can do 90 seconds on each without notes | [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — re-read before rehearsing |
| Sun 14 | 4 | Apply | Applications: 10 (46 total) · DSA prep 2h/day resumes here through April. No new reading | — | No new reading |
| Mon 15 | 2 | Close | Tag `v1.0` · final read of `docs/` for anything you can't defend. No new reading | Project closed; applications and interviews only | No new reading |

**Reading:** nothing new this week. If you re-read one thing, make it [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) — it's what interviewers push hardest on.

---

## Hours

*(Original human-hours plan — kept for reference; Dumbledore's nightly queue is the compressed schedule.)*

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

**Where the hours go:** **~22h reading**, ~138h building and testing, ~20h docs and evidence. Reading sits on Tue/Wed for the small items and in the first hour of Thu/Sat for the long ones. If a read overruns — and ch. 01, 03, 08 and 13 will — it eats build time, not sleep.

## Reading load at a glance

Every day's link is in its row above. This table is the same material with honest time costs, measured against the two days you already spent on the paper.

| Resource | Where it lands | Realistic cost |
|---|---|---|
| [Kafka paper](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf) §2–3 | W1 Tue | **2–3h** — you already spent this. Dense, worth it, done |
| [Kreps, *The Log*](https://web.archive.org/web/20140317082022/http:/engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) | W1 Wed + Thu | ~1.5h, split at "Logs in distributed systems" |
| [ch. 00](https://krivaltsevich.com/kafka-internals/00-overview.html) | W1 Wed | 30 min — it's an overview, not a dissection |
| [ch. 02](https://krivaltsevich.com/kafka-internals/02-wire-protocol.html) framing | W1 Thu | 45 min, framing section only |
| [ch. 12](https://krivaltsevich.com/kafka-internals/12-metadata-propagation.html) | W1 Sun | 40 min |
| [Message Format v2](https://kafka.apache.org/43/implementation/message-format/) | W3 Tue + Thu | 45m header section, 20m CRC paragraph |
| [ch. 01](https://krivaltsevich.com/kafka-internals/01-record-format.html) inner records | W3 Wed | 45 min — varints and zigzag only |
| [ch. 03](https://krivaltsevich.com/kafka-internals/03-storage-log-engine.html) index section | W3 Sat | 30 min, one section |
| [OSTEP File Journaling](https://pages.cs.wisc.edu/~remzi/OSTEP/file-journaling.pdf) | W3 Sun | ~1h for the journaling chapter |
| [ch. 16](https://krivaltsevich.com/kafka-internals/16-producer-client.html) accumulator | W4 Tue | 45 min |
| [ch. 09](https://krivaltsevich.com/kafka-internals/09-fetch-path.html) | W4 Sat, W8 Tue | 45 min each time, different sections |
| [ch. 13](https://krivaltsevich.com/kafka-internals/13-group-coordination.html) | W5 Tue–Thu, W6 Tue + Sat | **2.5h total**, split across four sittings |
| [ch. 08](https://krivaltsevich.com/kafka-internals/08-replication.html) | W7 Tue–Thu, W10 Sat | **2.25h total** — the densest chapter; it gets the most slots |
| [ch. 06](https://krivaltsevich.com/kafka-internals/06-network-and-threading.html) | W2 Thu | 30 min skim for the threading model |
| [ch. 17](https://krivaltsevich.com/kafka-internals/17-consumer-client.html) | W2 Mon | 25 min skim |
| [KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging) · [KIP-429](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol) | W4 Wed, W6 Wed | motivation sections only, 25 min each |
| [Gil Tene, *How NOT to Measure Latency*](https://www.youtube.com/watch?v=lJ8ydIuPFeU) | W9 Tue + Wed | 50 min each half at 1.25× |

**Total reading: ~22h across 10 weeks.** That is deliberately less than the earlier plan claimed, because the earlier plan was fiction. The hours that "freed up" went into the build column, where the real learning happens.

**Deliberately skipped:** [ch. 05](https://krivaltsevich.com/kafka-internals/05-tiered-storage.html) (tiered storage), [ch. 10](https://krivaltsevich.com/kafka-internals/10-kraft-consensus.html)–[11](https://krivaltsevich.com/kafka-internals/11-kraft-controller.html) (KRaft), [ch. 14](https://krivaltsevich.com/kafka-internals/14-transactions-eos.html) (transactions), [ch. 15](https://krivaltsevich.com/kafka-internals/15-share-groups.html) (share groups), [ch. 18](https://krivaltsevich.com/kafka-internals/18-security.html)–[21](https://krivaltsevich.com/kafka-internals/21-kafka-connect.html). All out of scope.

## Checkpoints you can fail

| # | Date | Test | If you fail it |
|---|---|---|---|
| 1 | 14 Dec ✓ | `kafka-topics.sh --list` against castle | Stop. Do not start storage until this passes. |
| 2 | 24 Dec ✓ | `mvn verify` green with official client | Cut scope: drop CreateTopics, hardcode topics in config |
| 3 | 24 Dec ✓ | `kafka-dump-log.sh` parses your segments | Non-negotiable. Fix the format, not the plan. |
| 4 | 27 Dec | 100k produce→consume, order preserved | **Earliest resume-ready date.** Start applications here if needed. |
| 5 | 29 Dec | One consumer stable for 60s | Drop group support; ship produce+fetch and say so |
| 6 | 31 Dec | Two consumers share, one dies, both resume | Drop cooperative rebalancing; eager only |
| 7 | 3 Jan | Follower LEO tracks leader | Fall back to single broker + written replication design doc |
| 8 | 5 Jan | Leader killed under acks=all, no acknowledged loss | Same fallback. Honest and weaker, still fine. |
| 9 | 9 Jan | README numbers reproducible from committed commands | Re-run; if still not reproducible, publish what you have and say so |

**No cuts on the compressed calendar (25 Dec):** the "If you fail it" column is from the original 10-week plan and is suspended — the deadline was moved in by packing rows per night, not by cutting features.

## Cut order, decided in advance (suspended 25 Dec 2026 — the compressed calendar cuts no features)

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
