# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- Phase 1 — **Week 4 started (row Thu 31 Dec built in the 25 Dec 21:00 cron)**:
  the produce path is live — Produce v3–8 with acks 0/1/all, InitProducerId v0–1, the
  delayed-response mechanism behind acks=all, partition logs on disk under `log.dirs`
  with a per-partition monitor. Week 3 (rows Thu 24 → Mon 28 Dec) was built in the 24 Dec
  catch-up and **Checkpoint 3 is green**. Next: Week 4 Fri 1 Jan — Fetch v4–11.

## Current Goal

- Week 4 (Tue 29 Dec – Mon 4 Jan): Produce, Fetch, and the official client — **Checkpoint 4**:
  official producer and consumer work end to end, 100k messages, order preserved.

## Completed

- `idea.md` — project rationale, scope cuts, and the resume claim it supports.
- `PLAN.md` — 10-week day-by-day schedule, 18h/week mapped to actual availability, with checkpoints and cut order.
- `context/` — six context files (this set), plus `AGENTS.md` as the entry point.
- Hermes desktop project `castle` anchored to this directory.
- **Mon 8 Dec** — `docs/00-mental-model.md`: the broker's 4 jobs in your own words.
- **Tue 9 Dec** — `docs/01-why-log-over-queue.md`: replayability, consumer-owned position, one offset per subscription.
- **Thu 10 Dec (reading half)** — Kreps' *The Log* finished, ch. 02 framing read.
- **Thu 10 Dec (build half, oracle)** — Kafka 3.9 running on 9093; `castle-smoke` produced and consumed (100 messages, 1 segment, 1789 bytes); `kafka-dump-log.sh` output matches `docs/dev-setup.md` (count 100, magic 2, crc 1741228805, isvalid true). Verified again on 11 Dec.
- **Thu 10 Dec (build half, code)** — `network/RequestFrame.read` implemented from the skeleton: 4-byte prefix via `readNBytes`, clean EOF → `null`, truncated prefix/body → `EOFException`, negative or >100 MB length → `IOException`. `RequestFrameTest` 6/6 green.
- **Thu 10 Dec (build half, header)** — `protocol/Header.parse` implemented: four relative reads in wire order, `-1` → null client id, cursor left at the body. `HeaderTest` 3/3 green. End-to-end against `Server`: `[conn 1] header: api_key=18(ApiVersions) api_version=4 correlation_id=1 client_id="nc-test"` for a hand-built frame. `mvn verify` 9/9 green.
- **Fri 18 Dec (recovery block — covers Fri 11, Sat 12, Sun 13, Mon 14, Thu 17, Fri 18)** —
  - `protocol/ByteWriter`, `protocol/ByteReader`: int8/16/32/64, bool, nullable string (int16 length, -1 = null), array header (int32 count, -1 = null array). `ByteCodecTest` 3/3.
  - `network/ResponseFrame.write` + dispatch in `network/Server`: response header v0 (correlation id echo), length prefix, api_key → handler switch (18, 3, 19), unknown api_key closes the connection.
  - `protocol/SupportedApis` (13 APIs, non-flexible caps), `protocol/ErrorCodes` (0, 3, 35, 36, 37, 38).
  - `broker/ApiVersionsHandler` v0–2; v4 request → v0-format body, error 35 + api list; client retries v2. `ApiVersionsHandlerTest` 3/3.
  - `broker/MetadataHandler` v0–8: brokers (node 1), cluster id, controller, partitions/leader/epoch/replicas/ISR/offline, `is_internal`, auto-create, null topics = all, authorized ops = INT32_MIN. `MetadataHandlerTest` 5/5 (incl. v3 vs v8 shapes).
  - `broker/CreateTopicsHandler` v0–4: create, duplicate → 36 + message, `validate_only`, rf must be 1 (−1 default), `INVALID_PARTITIONS`/`INVALID_REPLICATION_FACTOR`. `CreateTopicsHandlerTest` 4/4.
  - `broker/TopicCatalog`, `broker/BrokerState`: in-memory name → partition count; node 1, host, port, `castle-local-0001`.
  - `AdminClientIT` (failsafe): official `kafka-clients` 3.9 AdminClient against in-process castle — `createTopics` + `listTopics` round-trip, `describeCluster` via Metadata fallback. 2/2.
  - `mvn verify`: **24 unit + 2 IT green**.
  - **Checkpoint 1**: `kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic castle-cli-demo --partitions 3 --replication-factor 1` → `Created topic castle-cli-demo.`; `--list` → `castle-cli-demo`; duplicate create → Kafka's `TopicExistsException: Topic 'castle-cli-demo' already exists.` from our 36 + message. Handshake proved: ApiVersions v4 → 35 → v2 → Metadata v8 → CreateTopics v4.
  - `docs/week1-review.md` written (handshake transcript, version-field table, decisions).

- **Mon 21 Dec — Week 2 closed, CHECKPOINT 2 GREEN** (implemented 24 Dec catch-up) —
  - `protocol/ErrorCode`: the 6 error constants became a real enum (code + retriable flag, mirroring Kafka 3.9's `Errors.java` for the codes castle returns; none retriable). `ErrorCodes` class deleted. `ErrorCodeTest` 4/4.
  - `protocol/Responses.throttleTime(w, version, fromVersion)`: the version-guarded throttle prelude all three handlers share. Handlers now use `ErrorCode` + the helper; no hand-rolled preludes.
  - `config/BrokerConfig`: Kafka-style `key=value` loader for `server.properties` (`castle.host`, `castle.port`, `broker.id`, `cluster.id`, `num.partitions`; `#`/`!` comments, unknown keys reported+ignored, malformed lines rejected with line numbers). `castle.host`/`castle.port` system properties still override (tests' contract). `server.properties` added at repo root (9092). `Broker.main` loads it (file arg or `server.properties` in cwd), registers the SIGTERM/SIGINT shutdown hook. `BrokerConfigTest` 7/7.
  - **Decision recorded (probe on 9093 + Kafka 3.9 source)**: unknown api_key → close the connection; known key + out-of-window version → close the connection (KafkaApis: "the socket server will reject APIs ... and close the connection before handing them to the request handler"). The row's Done-when ("unknown API key returns UNSUPPORTED_VERSION") is empirically wrong — the UNSUPPORTED_VERSION response belongs to the ApiVersions handshake only (`KafkaApis.handleApiVersionsRequest`: "ApiVersions itself accepted at any version so an old client can always negotiate down"). castle now validates the version window at dispatch (except ApiVersions) and closes, matching the real broker; verified by raw-frame probes against both 9093 and castle.
  - `network/Server`: per-connection ordering documented as an invariant (one thread per connection, sequential read→handle→write loop); graceful shutdown (`close()` stops accepting, drains in-flight requests within 1 s, force-closes stragglers); structured one-line-per-request logging via `network/RequestLog` (`conn=N api=X v=V corr=C client=... reqBytes=... respBytes=... durMs=...`, hexdump behind `-Dcastle.hexdump=true`).
  - `ConcurrencyIT`: 50 concurrent pipelining clients (20 requests each), per-client correlation-id space, zero crossings, responses in request order; plus graceful-shutdown test (answer accepted work, accept loop exits, port refused). 2/2.
  - `test/harness/InProcessCastle`: the integration harness — in-process castle on an ephemeral port, start/wait/close; `AdminClientIT` now uses it, so every IT also exercises the real shutdown path.
  - `docs/01-protocol-codec.md`: week-2 design doc (prose + ASCII diagram): codec discipline (relative reads, version guards both sides, −1 vs 0 semantics), the ApiVersions handshake, and the verified bad-request table. Note: PLAN names it `01-*` while `01-why-log-over-queue.md` already exists — numbering clash flagged for Adhiraj, card followed as written.
  - `mvn verify`: **35 unit + 4 IT green** (2× AdminClientIT, 2× ConcurrencyIT). Checkpoint-2 CLI re-check: `kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create` → created; duplicate → `already exists`; `--list` → topic back. SIGTERM verified: response delivered, connection closed cleanly, port refused after.

## Completed (Week 3 — implemented 24 Dec catch-up, card t_8ac6fefa)

- **Thu 24 Dec — record batch v2 parser** —
  `com.castle.record`: `VarInt` (protobuf base-128 + zigzag; truncation and over-long
  encodings throw `IOException` at the boundary), `DefaultRecord` (decoded record,
  validation/tooling only), `RecordBatch` (61-byte fixed-header parse + validation,
  CRC, lazy `records()`). Golden fixture `src/test/resources/fixtures/record-batch-v2.bin`
  captured from 9093 (`castle-week3-0`, first 128 bytes; regeneration command in
  docs/02-record-batch.md). `VarIntTest` 7/7 (boundaries, 20k seeded round-trips, known
  wire bytes from the fixture, truncation/overlong). `RecordBatchTest` 8/8 — every
  assertion value is `kafka-dump-log.sh --print-data-log` output, field for field.
  `docs/02-record-batch.md` written (byte table checked against the real batch).
- **Fri 25 Dec — CRC-32C validation** — `RecordBatch.verifyCrc()`: `java.util.zip.CRC32C`
  over attributes..end of batch (baseOffset/batchLength/partitionLeaderEpoch/magic/crc
  excluded, so the append-time baseOffset rewrite stays legal). `CORRUPT_MESSAGE(2,
  retriable=false)` added to `ErrorCode`. `RecordBatchCrcTest` 4/4: fixture passes,
  every flipped byte inside the scope fails, rewriting baseOffset does not, code
  mapping pinned to Kafka's Errors.java.
- **Sat 26 Dec — LogSegment append + sparse offset index** — `com.castle.storage`:
  `LogSegment` (batches stored verbatim, base offset assigned per append = lastOffset+1
  by rewriting the 8 baseOffset bytes, positional `FileChannel` writes, header+CRC
  validated before anything touches disk), `OffsetIndex` (8-byte entries, int32 relative
  offset + int32 position, sparse at one entry per ~4 KB, binary-search lookup, torn
  tail entry dropped on load, clear+append for rebuild). Test-scope `TestBatches` batch
  writer (src/test only — the broker never re-serialises). `LogSegmentTest` 6/6: 1000
  appends → consecutive offsets 0..999; fetch at offset 734 (and 50 seeded offsets)
  returns the right record; sparse entry count ~19 for ~75 KB; deleted index rebuilt
  from a log scan; reopen continues the offset sequence; corrupt batch rejected without
  consuming an offset.
- **Sun 27 Dec — fsync policy, rolling, kill -9 crash test** —
  fsync decision (was an Open Question): **per batch** (`LogSegment.FLUSH_EVERY_BATCH`)
  — every append is `FileChannel.force`ed before it returns; the interval is a
  constructor parameter for the durability/throughput experiment. Reasoning and the
  Kafka-contrast in docs/03-write-path.md. `PartitionLog`: `<topic>-<partition>/` dirs,
  rolling by size (next append past the limit starts a segment at nextOffset),
  cross-segment reads via TreeMap floor lookup, recovery open. Startup recovery: the
  restore walk stops at a truncated, unparseable, CRC-invalid, or offset-discontinuous
  trailing batch and truncates the file at the last complete batch. Crash test: separate
  child JVM (CrashWriter, test
  scope) appends in a loop and is SIGKILLed mid-stream; recovery shows every offset
  0..end decoding to the right value (no phantom records) and appends continue with no
  gap. `PartitionLogTest` 3/3.
- **Mon 28 Dec — CHECKPOINT 3 GREEN** — startup truncation proven at file level
  (40-byte torn prefix removed, offsets unaffected); `docs/03-write-path.md` (write-path
  prose + ASCII diagram + fsync decision + recovery). **Checkpoint 3 proof**:
  `kafka-dump-log.sh --print-data-log` (Kafka 3.9) parses a castle segment — three
  fixture batches appended by castle at base offsets 0/3/6, all `isvalid: true` (the
  same CRC survives the append-time baseOffset rewrite), payloads decoded.
  `mvn verify`: **63 unit + 4 IT green, BUILD SUCCESS (6.2 s)**, `-Xlint:all -Werror`
  clean.
- **24 Dec — review round 1 (card t_8ac6fefa): storage/recovery correctness fixes** —
  four MAJOR defects the reviewer reproduced, each now with a regression test:
  (1) a corrupt (non-monotonic) index file is deleted and rebuilt on open instead of
  failing the open, and the failed index's channel no longer leaks (`OffsetIndex`
  closes its channel when load fails);
  (2) recovery validates every index entry against the log (position inside the file,
  bytes parse as a batch, batch baseOffset matches the entry) before trusting it — a
  stale entry can no longer rewind the log end offset and make the next append reuse
  offsets; any mismatch clears the index and the walk starts at 0, rebuilding it;
  (3) `nextOffset` advances by `lastOffsetDelta + 1`, not `recordCount` — a CRC-valid
  header that disagrees with its body can no longer create unreadable offsets;
  (4) `append(byte[])` requires exactly one complete batch — trailing bytes or a
  second concatenated batch are rejected before anything touches disk (Week 4's
  produce handler will call `append` once per batch).
  Plus: a non-last segment with a truncated tail now fails the open loudly (it was
  rolled complete — that is damage, not a torn tail); `open` itself rebuilds a missing
  index; docs/02 attributes-bit and record-boundary notes corrected to the Kafka 3.9
  masks / hexdump; the checkpoint dump output is pasted untrimmed in docs/02 + docs/03
  (with `deleteHorizonMs`); `-Werror` added to the pom so the build enforces
  context/code-standards.md. `mvn verify`: **68 unit + 4 IT green, BUILD SUCCESS**.
- **24 Dec — review round 2 (card t_8ac6fefa): recovery gate + parse overflow** —
  (1) the recovery walk (`restoreFromLog`), the per-entry index validation
  (`validatedWalkStart`), and `rebuildIndex` now require every batch to **verify
  CRC-32C and continue the offset sequence** (`baseOffset == previous lastOffset + 1`)
  — a broker-shaped complete-length batch with a torn body (patched baseOffset, zeroed
  body bytes) no longer sets nextOffset past a batch whose bytes never landed, and a
  trailing CRC-valid batch with a rewound baseOffset can no longer rewind the log end
  and make the next append reuse offsets; both shapes truncate on a tolerant open and
  fail an intolerant one, each with a regression test (`aCompleteLengthBatchWithATornBodyIsTruncatedNotTrusted`,
  `aTrailingBatchWithARewoundBaseOffsetCannotRewindTheLogEnd`,
  `rebuildIndexNeverCoversADamagedTail`);
  (2) `RecordBatch.parse` computes the total size in `long` — `batchLength =
  Integer.MAX_VALUE` used to overflow negative, skip every guard and die in
  `slice.limit()` with an unchecked exception the produce path would never map to
  CORRUPT_MESSAGE (boundary test added);
  (3) a failed `LogSegment.open` no longer leaks the log channel + index (closed on
  the throw path);
  (4) `clean verify` now actually passes `-Werror`: two pre-existing test-scope
  warnings surfaced by the clean build are fixed (BrokerConfigTest trailing
  whitespace in a text block; InProcessCastle's `close()` declared `throws Exception`
  plus an unreferenced probe socket). `mvn clean verify`: **72 unit + 4 IT green,
  BUILD SUCCESS**.
- **24 Dec — review round 3 (card t_8ac6fefa): APPROVED** (contract lens) — all
  deliverables and DONE WHEN items re-verified on a clean build; rounds 1–2 fixes
  re-probed green; `mvn -B clean verify`: 72 unit + 4 IT; Checkpoint 3 re-run
  (3 batches, bases 0/3/6, all `isvalid: true`); kill -9 crash test live green.
  Non-blocking follow-ups carried to the Week 4 build: (a) ~~`docs/daily/2026-12-28.md`
  still quotes "63 unit + 4 IT"~~ — resolved 24 Dec (addendum added, count is 72 + 4);
  (b) the fixture's records all have null keys, so the Thu 24 "prints key" Done-when
  is only exercised as null — add a keyed-record case asserting
  `DefaultRecord.keyAsString()` round-trips; (c) the per-row test counts above
  (6/6, 3/3) are pre-review and superseded by the round bullets; (d) code-standards
  asks the fsync policy to be logged at startup — wire the log line when `Broker`
  opens `PartitionLog` in the produce path.

## Completed (Week 4 — row Thu 31 Dec built 25 Dec 21:00 cron)

- **Thu 31 Dec — Produce v3–8, InitProducerId v0–1, delayed acks=all** —
  - `broker/ProduceHandler`: parses ProduceRequest v3–8 (transactional_id nullable,
    acks, timeout_ms, topics[] → name, partitions[] → index + records bytes). Every
    partition entry is validated before anything is appended — topic/partition exists,
    batches split by batchLength, magic-2 header, recordCount ≥ 1, lastOffsetDelta ≥ 0,
    CRC-32C; acks other than -1/0/1 → INVALID_REQUIRED_ACKS (21). Appends through
    `storage/PartitionLogs`; never decodes a record. Response per partition, request
    order: index, error, baseOffset (assigned), logAppendTime -1 (CreateTime),
    logStartOffset (v5+), recordErrors [] + errorMessage null (v8+); throttle_time_ms
    AFTER the array (v1+) — the one postlude in castle. Error defaults (baseOffset -1,
    logStartOffset -1, null message) and codes 3 / 2 / 21 / 56 / 7 pinned against
    raw-frame probes of reference Kafka 3.9 on 9093.
  - acks: 0 → `ProduceReply.Silent` (nothing on the wire), 1 → `Answer` after the append,
    -1 → `DelayedResponse` waiting for `durableOffset ≥ lastOffset + 1`.
  - `broker/DelayedResponse` + `broker/DelayedOperations`: condition + deadline + future;
    watch list keyed by (topic, partition); checked at registration and re-checked by
    every append (`maybeComplete`); the shared lock orders registration vs append so a
    wakeup cannot be lost; the connection thread waits with the request's timeout_ms as
    the bound (expires to REQUEST_TIMED_OUT). No purger thread: the waiter is its own
    timer (Kafka needs one because no thread waits per request).
  - `storage/PartitionLogs`: `<log.dirs>/<topic>-<partition>/`, opened/recovered lazily.
    `PartitionLog` public methods synchronized — one monitor per partition (concurrent
    producers on virtual threads must not interleave offset assignment, batch write and
    index append); rolled segments are forced before rolling; `durableOffset` added to
    `LogSegment` (volatile, advanced by `force`, adopted on open) and exposed on
    `PartitionLog`.
  - `broker/InitProducerIdHandler` v0–1: null transactional id → error 0, fresh producer
    id (BrokerState `AtomicLong` from 0), epoch 0; non-null → NOT_COORDINATOR (16)
    (transactions out of scope; same answer the 9093 broker gave to the probe).
  - `config/BrokerConfig` `log.dirs` (default `data`) + startup banner logs `log.dirs`,
    `log.segment.bytes` and the fsync policy (review follow-up (d)). `server.properties`
    carries `log.dirs=data`.
  - `network/Server`: `Dispatch` sealed Answer / Silent / Delayed; acks=0 requests log
    `respBytes=0 note=no response: acks=0`.
  - `protocol/ErrorCode`: +`REQUEST_TIMED_OUT(7,true)`, `NOT_COORDINATOR(16,true)`,
    `INVALID_REQUIRED_ACKS(21,false)`, `KAFKA_STORAGE_ERROR(56,true)`; retriable flags
    re-pinned against kafka-clients (`Errors.forCode(code).exception() instanceof
    RetriableException`) — CORRUPT_MESSAGE and UNKNOWN_TOPIC_OR_PARTITION are retriable
    in Kafka, correcting the Week 2 assertion that none were. `ErrorCodeTest` now pins
    against the library. `ByteWriter.raw` / `ByteReader.bytes` for the records field.
  - Tests: `ProduceHandlerTest` 17 (incl. 8×25 concurrent producers → offsets 0..199,
    acks=-1 held under a 2-batch flush interval and released by the force, timeout),
    `InitProducerIdHandlerTest` 3, `DelayedResponseTest` 5, `DelayedOperationsTest` 3,
    `ProducerIT` 4 (official KafkaProducer: 1,000 records with the default idempotent
    producer, acks=all, acks=0, Metadata auto-create; records decoded back from disk).
    `InProcessCastle` now owns a temp log dir (`logDir()`, `state()`, closes the state).
    Review follow-up (b): `TestBatches.batchWithKeys` + a keyed-record case in
    `RecordBatchTest`.
  - Verification: `mvn -B clean verify` → **101 unit + 8 IT green, BUILD SUCCESS (9 s)**.
    Done-when: `seq 1 1000 | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092
    --topic castle-produce-demo` → exit 0; request log shows ApiVersions v4→v2, Metadata
    v8, **InitProducerId v1**, Produce v8 (one 10,961-byte request, respBytes 69);
    `kafka-dump-log.sh --print-data-log` on `data/castle-produce-demo-0/…log` → one batch,
    `baseOffset: 0 lastOffset: 999 count: 1000 producerId: 0 producerEpoch: 0 … isvalid:
    true`, 1,000 payloads. Demo log dir remains at `data/` (gitignored).
  - Review-round-3 follow-ups: (a) closed 24 Dec; (b) closed (keyed-record test); (c)
    superseded; (d) closed (fsync policy in the startup banner). All four closed.

## In Progress

- Nothing in flight. Thu 31 Dec row built; next row Fri 1 Jan (Fetch v4–11).

## Next Up

- **Fri 1 Jan — Fetch v4–11** — `session_id=0`, high watermark = LEO; 30m on
  `FetchRequest.json` fields first. Done when `kafka-console-consumer.sh --offset 0`
  prints everything. Then Sat 2 Jan (ListOffsets v1–5 + zero-copy fetch), Sun 3 Jan
  (100k produce→consume end-to-end), Mon 4 Jan (`docs/04-read-path.md` + CI wiring).
- All four review-round-3 follow-ups are closed (see the Thu 31 Dec bullet above).
- After Checkpoint 4: expand `docs/01-protocol-codec.md` and `docs/01-why-log-over-queue.md` into README prose (the numbering clash noted on 21 Dec suggests the design-chapter numbers may be renumbered before then).

## Open Questions

- Whether the offsets log should be a real compacted topic or a plain append-only file with periodic rewrite. Decide before Week 6.
- ~~Exact fsync default~~ **Resolved 27 Dec**: per batch, documented under Architecture Decisions and docs/03-write-path.md.

## Architecture Decisions

- **fsync per batch is the castle default** (resolved Sun 27 Dec). Every append is
  `FileChannel.force`ed before `append()` returns, so the durability claim is simple:
  acknowledged = on disk, even across an OS crash. `kill -9` alone never needed this
  (the page cache survives process death) — the policy exists for the power-cut case
  and for the interview contrast with Kafka, which defaults to no fsync at all and
  leans on replication. The interval is a constructor parameter
  (`LogSegment.FLUSH_EVERY_BATCH` = 1); measuring the throughput trade is deliberately
  left as an experiment, not a default.

- **acks=all waits on `durableOffset` through a real delayed response** (resolved 25 Dec).
  `ProduceHandler` appends, then for acks=all registers a `DelayedResponse` whose
  condition is `durableOffset >= lastOffset + 1` on each partition's log; the connection
  thread waits with the request's `timeout_ms` as the bound, and the timeout body answers
  REQUEST_TIMED_OUT (7, retriable). `durableOffset` is the fsynced prefix — with one
  broker and no replicas it stands in for the high watermark; Week 7 replaces the
  condition with the HW and the mechanism does not change. Kafka needs a purger thread
  because no thread waits per request; castle's virtual-thread-per-connection waiter is
  its own timer, so what remains is the watch list (keyed by topic-partition, checked at
  registration and re-checked on every append) plus the bounded wait.

- **One monitor per partition log.** `PartitionLog`'s public methods are synchronized —
  concurrent producers on virtual threads must not interleave offset assignment, batch
  write and index append (the miniature of Kafka's per-log append lock). A rolled segment
  is forced before the roll so `durableOffset` stays a partition-wide guarantee;
  `durableOffset` is volatile for the delayed-response condition read.

- **Bad api_key / bad version close the connection; only ApiVersions answers with an error**
  (resolved empirically against reference Kafka 3.9 on 9093, cross-checked in `KafkaApis.scala`
  and `SocketServer.scala`: unknown key → `InvalidRequestException` → close; out-of-window
  version → rejected before the handler → close; ApiVersions is "accepted at any version so an
  old client can always negotiate down" and answers 35 + a v0-format api list). A bad frame
  never kills the connection thread, the accept loop, or the process.

- **Java 21 over 17 or 25** — installed and default on this machine; virtual threads are stable since 21, which is the whole concurrency story.
- **Non-flexible protocol versions only** — avoids compact strings and tagged fields entirely; the single largest time saving in the project.
- **Static partition assignment instead of a controller** — automatic leader election is a Raft problem and a separate project; documented as a boundary in the README.
- **`kafka-clients` is test scope only** — if the broker could use Kafka's own classes, the exercise proves nothing.
- **No database** — all state is files in the log directory, rebuilt on startup.
- **Auto-created topics get 1 partition** (`TopicCatalog.defaultPartitions`) — single broker; no replica assignment to invent yet.
- **ApiVersions advertises all 13 planned APIs** (caps from PLAN.md) even when only some have handlers; the version window is the contract, unimplemented keys close the connection.
- **Authorized operations are always INT32_MIN** — the "not requested / unknown" value; there are no ACLs.
- **Cluster id is a literal** — `castle-local-0001`; never generated.

## Session Notes

- Read `PLAN.md` before starting any work; it is the schedule and the scope authority.
- Read `idea.md` for why any given subsystem exists and which cuts were deliberate.
- Reference broker runs on 9093, castle on 9092. Never swap them — 9092 is what the official client defaults to.
- Current date is Fri 18 Dec 2026, ~01:45 IST. Checkpoint 1 was reached at the end of the recovery block. The reference broker is still stopped; castle was run for the CLI check and stopped again.
- Full free days, no college: **25–27 Dec** and **1–3 Jan**. Use them to absorb exam-period slippage inside the current week, and to read the next week's material early — not to start the next week's code before the current checkpoint is green.
- The two `docs/` files written so far are bullet lists. That's fine as working notes, but `PLAN.md` asks for "a paragraph plus a diagram" — expand them before they become the README's design chapter. (`docs/week1-review.md` is the first one with real prose.)
- **24 Dec 2026 — operating model changed:** Dumbledore implements the daily PLAN.md row (21:00 cron in the `dumbledore` profile; catch-up 24–28 Dec), Tom runs the daily walkthrough over the diff + `docs/daily/YYYY-MM-DD.md`, and Adhiraj's study hours (18 h/week) go to CS:APP + Rust. See PLAN.md's "Your week, every week". Reading items are dropped. Single-subject days: Mon–Thu CS:APP, Fri–Sun Rust; same weekly totals (CS:APP 5h, TRPL 2h50m, rustlings 2h50m, lab 4h30m, walkthrough 2h50m).
- **25 Dec 2026 21:00 cron — the Week 4 row dated Thu 31 Dec was built ahead of its date**
  (since 24 Dec the row order is the queue; the 1-hour reading rows Tue 29 / Wed 30 have
  no build items and were skipped). Reference Kafka on 9093 was started for raw-frame
  probes and stopped again; castle ran on 9092 for the console-producer demo and was
  stopped with SIGTERM. `data/` holds the demo partition log (gitignored runtime state).
- **25 Dec 2026 — deadline compressed to Sun 10 Jan 2027:** PLAN.md's "Compressed finish
  schedule (26 Dec 2026 → 10 Jan 2027)" is the calendar — two rows a night (three on
  Sat 9 Jan), no feature is cut. Nightly pipeline: Dumbledore builds 21:00 → Bellatrix
  reviews, re-runs `mvn verify` at 23:30 and, on APPROVE, commits and pushes to
  `origin master`. Catch-up push: `84c9d01`.
