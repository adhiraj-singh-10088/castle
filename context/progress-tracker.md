# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- **Week 7 replication I started — W7 Thu 21 Jan (multi-broker process model +
  Metadata) and W7 Fri 22 Jan (follower fetcher) landed (2 Jan 21:00 cron)**:
  three brokers start from one command (`java -cp target/classes com.castle.Cluster`
  reads the new `cluster.properties`); every broker builds the same static
  `ClusterTopology` (nodes, controller, per-partition leader + replica list) and
  Metadata reports all brokers, the leader and the replica/ISR lists; the official
  client bootstrapped only to a follower finds the leader and produces. Each follower
  broker runs a `ReplicaFetcher` thread: Fetch v11 with `replica_id` set, long-polling
  the leader, appending the returned batches verbatim — follower logs are byte-for-byte
  the leader's (cmp + `kafka-dump-log.sh` `isvalid: true`). Non-leaders answer
  NOT_LEADER_OR_FOLLOWER (6) for produce/fetch. ISR is still the replica list and
  HW = LEO — the Sun 3 Jan rows (ISR tracking, acks=all groundwork) close Checkpoint 7.

## Current Goal

- **Week 7 — next: Sun 3 Jan night — W7 Sat 23 Jan (ISR tracking by recency,
  `replica.lag.time.max.ms` equivalent) + W7 Sun 24 Jan (acks=all groundwork: hold
  the response until HW passes the record) → Checkpoint 7**. Then Mon 4 Jan:
  W7 Mon 25 Jan (`docs/07-replication.md`) + W8 Thu 28 Jan (truncate-to-HW + min ISR).
  Checkpoints 1–6 are green (4 → 27 Dec, 5 → 29 Dec, 6 → 31 Dec); 7 is due 3 Jan.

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

## Completed (Week 4 — rows Fri 1 Jan + Sat 2 Jan built 26 Dec 21:00 cron)

- **Fri 1 Jan — Fetch v4–11** —
  - `broker/FetchHandler` + `broker/FetchReply` (Answer / Delayed): parses v4–11 in schema order
    (replica_id, max_wait_ms, min_bytes, max_bytes, isolation_level, session_id/session_epoch
    v7+, topics with current_leader_epoch v9+ / log_start_offset v5+ / partition_max_bytes,
    forgotten_topics_data v7+, rack_id v11+). Response per partition: index, error, high_watermark
    = LEO, last_stable_offset = LEO, log_start_offset (v5+), aborted_transactions (v4+; -1 null,
    0 empty for unknown topic per 9093 probe), preferred_read_replica -1 (v11+), records field.
    Top-level error_code + **session_id 0** (v7+) — fetch sessions are out of scope, the client
    accepts 0 as "no session" and keeps sending full requests. Unknown topic/partition → 3;
    offset below log start or past LEO → **OFFSET_OUT_OF_RANGE (1)**; fetch at LEO → error 0 with
    empty records (length 0). Error shapes pinned to reference Kafka 3.9 raw-frame probes
    (26 Dec): unknown topic aborted_transactions count 0; out-of-range -1; hw/lso/start -1.
  - Delayed fetch: when `min_bytes` unmet and `max_wait_ms > 0`, the answer is a
    `DelayedResponse` on the same watch list as acks=all (condition re-checked on every append
    to the requested partitions, deadline returns the current snapshot). Already-available data
    completes at registration; error-only requests answer immediately.
  - Records are returned whole batches starting at the batch containing `fetch_offset` (the
    consumer filters records before its offset, like Kafka); `max_bytes` caps extra batches but
    the first batch is always returned (`partition_max_bytes` and request `max_bytes` budget).
  - `protocol/ErrorCode`: +`OFFSET_OUT_OF_RANGE(1, false)` (flag pinned via kafka-clients).
  - Tests: `FetchHandlerTest` 14 (all versions 4–11 parse with their field windows, HW/LSO/LEO,
    error shapes, whole-batch-at-middle-offset, max_bytes progress, delayed wake-on-append and
    timeout, session ignored); `ConsumerIT` 4 (official KafkaConsumer: assign+seek 0 reads 200
    in order, seekToBeginning via ListOffsets earliest, seekToEnd via ListOffsets latest then
    new records, tiny max.partition.fetch.bytes pages through 100 records).
- **Sat 2 Jan — ListOffsets v1–5 + zero-copy fetch** —
  - `broker/ListOffsetsHandler`: v1–5; request replica_id, isolation_level (v2+), topics/
    partitions (partition_index, current_leader_epoch v4+, timestamp). Response throttle_time_ms
    (v2+), topic/partitions (index, error_code, timestamp, offset, leader_epoch v4+).
    timestamp -2 = EARLIEST → firstOffset; -1 = LATEST → nextOffset; response timestamp -1,
    leader_epoch 0; unknown topic/partition → 3 with -1/-1/-1; timestamp ≥ 0 is the documented
    stub (error 0, offset/timestamp -1) — only earliest/latest are in this row. Probed against
    9093 on 26 Dec (exact field values pinned in `ListOffsetsHandlerTest` 9/9).
  - Zero-copy read path: `record/RecordBatch.readSummary` parses the 61-byte header only (no
    record bytes, no whole-batch array); `LogSegment.positionOf` / `summaryAt` locate the batch
    at an offset from the sparse index + header walk; `storage/LogRange` + `PartitionLog.readRange`
    return complete batches as **file slices** (channel, position, length) coalesced per segment,
    capped by maxBytes/HW, under the partition monitor; `protocol/ResponseBody` is an ordered
    list of byte parts and file parts (`FileChannel.transferTo` → `sendfile(2)` on Linux);
    `ResponseFrame` writes to a channel; `network/Server` accepts on `ServerSocketChannel` and
    serves each connection on a blocking `SocketChannel` (request reading still via
    `Channels.newInputStream`). `ResponseBody.toByteArray()` exists for tests only.
  - `DelayedResponse` now carries `ResponseBody` (Produce wraps its bytes body); `ProduceReply`
    unchanged. `Server` dispatch adds Fetch (key 1) and ListOffsets (key 2).
  - `RequestLog` serialises whole lines on a static `ReentrantLock`: synchronous `System.out`
    monitor contention from many virtual threads pins carriers (surefire's forwarding stream
    exposed it as a ~1-in-4 hang of `ConcurrencyIT`; 20/20 green after the lock, all ITs green).
  - Tests: `LogRangeTest` 5 (middle offset, maxBytes first-batch rule, HW cap, per-segment
    slices across a roll, empty/error bounds); `FetchThroughputBenchmark` (manual, not a surefire
    test): 128 MB loopback file — transferTo 2,511 MB/s vs heap copy 1,256 MB/s = **2.00×**.
  - Verification: `mvn -B clean verify` → **BUILD SUCCESS, 129 unit + 12 IT green** (13.9 s),
    `-Xlint:all -Werror` clean.
  - Done-when CLI demo (castle on 9092, topic `castle-fetch-demo`, 1,000 records): console
    consumer `--partition 0 --offset 0` → 1,000 lines "Processed a total of 1000 messages";
    `--partition 0 --from-beginning` → same 1,000; default-latest consumer started before a
    fresh 5-record produce printed only `late-1..late-5` ("Processed a total of 5 messages");
    `kafka-get-offsets.sh` → `castle-fetch-demo:0:1000`. Request log: ApiVersions v4→v2,
    Metadata v8, **ListOffsets v5** 3×, **Fetch v11** 20×, Produce v8, InitProducerId v1.

## Completed (Week 4 — rows Sun 3 Jan + Mon 4 Jan built 27 Dec 21:00 cron)

- **26 Dec review blocker fixed (Bellatrix: REQUEST CHANGES) — delayed watcher leak** —
  - `broker/DelayedResponse.whenDone(Runnable)`: the future's completion hook; runs once
    when the body completes, whether the condition was met or the deadline expired.
  - `broker/DelayedOperations.watch` registers `response.whenDone(() -> unwatch(key,
    response))`, so every completed wait removes itself from the watch list — an idle
    consumer's empty polls no longer accumulate (was one watcher + the captured request
    per empty poll, per partition, until the next append).
  - `DelayedOperations.watcherCount()` package-private test accessor;
    `DelayedOperationsTest` 4/4 green (`timedOutResponsesLeaveTheWatchListWithoutAnAppend`,
    plus count assertions on the append path and immediate completion).
  - Review NITs folded in: the tautological `preferredReadReplica` assertion in
    `FetchHandlerTest` is now a plain expectation; `protocol/ChannelWrites` is public and
    `ResponseFrame` uses it (the duplicate `writeFully` copy is gone).

- **Sun 3 Jan — 100k message produce→consume, order verified** —
  - `EndToEnd100kIT` (1 test, failsafe): official `KafkaProducer` (default idempotent)
    sends 100,000 records on one partition with a callback per record — every send
    acknowledged, log end offset exactly 100,000; the official `KafkaConsumer`
    (`assign()` + `seek(0)`) reads all 100,000 in order, asserting offset == position,
    `key-i`, `value-i` per record, and that nothing follows the last. Passes in ~1.3 s
    inside `mvn verify`; nothing the official client exposed at this scale needed a fix.
  - CLI proof (castle live on 9092, scratch log dir, topic `castle-100k-demo`):
    `seq 1 100000 | kafka-console-producer.sh` → exit 0 in 3.0 s (request log: 1
    InitProducerId v1, 79 Produce v8 requests); `kafka-console-consumer.sh --partition 0
    --from-beginning --max-messages 100000` → 100,000 lines in 2.8 s, `Processed a total
    of 100000 messages`, line N == value N for every line (`awk`), Fetch v11 responses
    of 1,048,202 and 240,612 bytes then a 78-byte empty poll at LEO (durMs=506).
  - Observation recorded: the console consumer WITHOUT `--partition` uses the group
    coordinator (`FindCoordinator v2`), which is Week 5's row — castle advertises the key
    but has no handler yet and closes the connection on it (by design). CLI demos carry
    `--partition 0` until Week 5.

- **Mon 4 Jan — `docs/04-read-path.md` + CI wiring** —
  - `docs/04-read-path.md`: the read path end to end (paragraph + ASCII diagram): Fetch
    request → `PartitionLog.readRange` (TreeMap floor, sparse-index lookup + 61-byte
    header walk, `LogRange` slices coalesced per segment) → `ResponseBody` (bytes +
    file parts) → `FileChannel.transferTo`/`sendfile`; decisions defended (whole
    batches/consumer filters, zero-copy + benchmark table, sessionless fetch, HW = LSO
    = LEO, delayed fetch on the shared watch list with self-removing watchers,
    ListOffsets earliest/latest, 9093-pinned error shapes); Checkpoint 4 proof and CLI
    transcript. Benchmark re-run 27 Dec: transferTo 2,495 MB/s vs heap copy 1,293 MB/s
    = 1.93× (128 MB loopback; earlier runs 2.00× / 1.94×).
  - CI wiring: `.github/workflows/ci.yml` — on push to `master` and pull_request;
    `ubuntu-latest`, `actions/checkout@v4`, `actions/setup-java@v4` (temurin 21, maven
    cache), `mvn -B clean verify`; uploads surefire/failsafe reports on failure.
    `README.md` minimal placeholder with the workflow badge
    (`actions/workflows/ci.yml/badge.svg`). Badge goes green only after Bellatrix pushes
    — the workflow runs the same command verified locally tonight.
  - Verification: `mvn -B clean verify` → **BUILD SUCCESS, 130 unit + 13 IT green**
    (15.3 s), `-Xlint:all -Werror` clean.
  - **Checkpoint 4 GREEN** — official producer and consumer work end to end, 100k
    messages, order preserved. Earliest resume-ready date.

## Completed (Week 5 — rows Thu 7 Jan + Fri 8 Jan built 28 Dec 21:00 cron)

- **Thu 7 Jan — FindCoordinator v0–2 + group registry; JoinGroup v0–5 state machine** —
  - `broker/GroupCoordinator`: the in-memory group registry and the classic membership
    state machine (`EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE`, a
    generation on every completed rebalance). Per group: members (member id, nullable
    `group_instance_id`, ordered protocols name → opaque metadata, session/rebalance
    timeouts, awaiting-join flag, stored assignment), pending member ids, pending
    join/sync waiters. Member ids are opaque (`member-<uuid>`); the `group_instance_id`
    map covers v5 static membership (a static member joins in one request — no
    MEMBER_ID_REQUIRED — a duplicate instance id replaces the old member, a member id
    carrying another member's instance id gets FENCED_INSTANCE_ID 82).
  - JoinGroup rules: empty group id → 24; session timeout outside Kafka's defaults
    6000–1800000 → 26; protocol type mismatch / no protocol every member supports → 23;
    a non-empty member id with no group/member → 25 (all pinned on 9093). v4+ dynamic
    join with empty id → MEMBER_ID_REQUIRED (79) plus a generated id, added to the
    pending set; the rejoin with that id becomes a real member (v0–3 join in one step).
    A new member (or the leader, or changed metadata) starts a rebalance: every member
    must rejoin; a completing member gets the response immediately, earlier callers wait
    on a `DelayedResponse` bounded by the rebalance timeout (expiry drops members that
    never rejoined and completes with the ones that did). Protocol selection is Kafka's
    voting rule (members vote for their first common protocol); the leader keeps the
    role if it rejoined, else the first rejoined member leads. The leader's response
    lists every member with the metadata for the SELECTED protocol; followers get an
    empty members array.
  - `broker/FindCoordinatorHandler` (key 10, v0–2): key (+ key_type from v1; v0 is a
    group lookup). Single broker → every group key resolves to this node, error 0,
    error_message the literal `"NONE"` (v1+), v0 has no throttle/message; key_type 1
    (transaction) → NOT_COORDINATOR (16) with node -1/host ""/port -1 (transactions out
    of scope, consistent with InitProducerId); unknown key_type → INVALID_REQUEST (42).
    All shapes pinned from 9093 raw probes on 28 Dec.
  - `broker/JoinGroupHandler` (key 11, v0–5) + `broker/JoinGroupReply`
    (Answer/Delayed): request group_id, session_timeout_ms, rebalance_timeout_ms (v1+,
    defaulted to session timeout if ≤0), member_id, group_instance_id (v5+, nullable),
    protocol_type, protocols[] { name, metadata bytes }; response throttle (v2+),
    error_code, generation_id, protocol_name, leader, member_id, members[]
    { member_id, group_instance_id (v5+), metadata }. Malformed protocol metadata
    length → INVALID_REQUEST (42) rather than a crash; responses checked against the
    9093 error probes (23/24/25/26/79).
  - `protocol/ErrorCode`: +ILLEGAL_GENERATION(22), INCONSISTENT_GROUP_PROTOCOL(23),
    INVALID_GROUP_ID(24), UNKNOWN_MEMBER_ID(25), INVALID_SESSION_TIMEOUT(26),
    REBALANCE_IN_PROGRESS(27), INVALID_REQUEST(42), MEMBER_ID_REQUIRED(79),
    FENCED_INSTANCE_ID(82). Flags pinned to kafka-clients in `ErrorCodeTest`.
  - Tests: `FindCoordinatorHandlerTest` 5; `JoinGroupHandlerTest` 14 (79 → rejoin →
    generation 1 + leader flag; v0/v3 direct join; metadata for the selected protocol;
    second member rebalance with delayed response and follower empty member list;
    timeout dropping a non-rejoined member; protocol voting tie; static join + fencing;
    all error shapes).
- **Fri 8 Jan — SyncGroup v0–3 relay** —
  - `broker/SyncGroupHandler` (key 14, v0–3) + `broker/SyncGroupReply`: request
    group_id, generation_id, member_id, group_instance_id (v3+, nullable), assignments[]
    { member_id, assignment bytes }; response throttle (v1+), error_code, assignment
    bytes. The leader's map is stored per member unchanged (a member missing from the
    map gets an empty blob, like Kafka's fill-in); the leader is answered at once, a
    follower waits on a delayed response until the leader's SyncGroup arrives; a timed
    out follower wait resets the group to PREPARING_REBALANCE with
    REBALANCE_IN_PROGRESS (27). Validation order matches 9093: member (25) before
    generation (22), PREPARING_REBALANCE → 27, empty group id → 24, STABLE re-sync
    returns the stored bytes. Assignment bytes are never decoded.
  - `BrokerState.groups()`; `network/Server` dispatch adds keys 10/11/14; the
    request-log rejection note now distinguishes an out-of-window version from an
    advertised-but-unimplemented key ("api_key 9 advertised but not implemented yet"
    for the OffsetFetch line that follows every successful SyncGroup).
  - Tests: `SyncGroupHandlerTest` 6 (byte-for-byte relay v0–3, follower wait resolved
    by the leader's map, missing member empty blob, STABLE re-sync, errors 22/24/25/27).
- **Done-when through the official client — `ConsumerGroupIT` (1 test, failsafe)**:
  official `KafkaConsumer` (`group.id`, `subscribe`, 2-partition topic) → request log
  FindCoordinator v2 → JoinGroup v5 (63-byte MEMBER_ID_REQUIRED response) → JoinGroup v5
  (gen 1 leader response) → SyncGroup v3; the rebalance listener receives exactly
  partitions 0 and 1, `consumer.groupMetadata().memberId()` is non-empty and
  `generationId() >= 1`. After SyncGroup the consumer sends OffsetFetch v5 (Week 6):
  castle closes the connection by design — the IT waits on the assignment callback and
  tolerates post-assignment retries.
- **Verification:** `mvn -B clean verify` → **BUILD SUCCESS, 155 unit + 14 IT green**
  (15.4 s), `-Xlint:all -Werror` clean. CLI demo (castle on 9092 with a scratch log
  dir, topic `castle-group-demo` 2 partitions, 10 produced records): console consumer
  `--group castle-group-demo-consumers --from-beginning` → request log FindCoordinator
  v2 → JoinGroup v5 (79 then join) → SyncGroup v3 → OffsetFetch v5 rejected as
  advertised-not-implemented (consumer prints 0 messages until Week 6's OffsetFetch).

## Completed (Week 5 — rows Sat 9 Jan + Sun 10 Jan built 29 Dec 21:00 cron) — CHECKPOINT 5 GREEN

- **Sat 9 Jan — Heartbeat v0–3, LeaveGroup v0–3, session expiry, DescribeGroups v0–4** —
  - `broker/GroupCoordinator`: per-member session deadlines on an injectable
    `LongSupplier` nanosecond clock (default `System::nanoTime`). `heartbeat(...)`
    validates in Kafka's order (group id 24 → group missing 25 → static instance
    mapping 25/82 → member 25 → generation 22) and answers by state — NONE in STABLE
    and COMPLETING_REBALANCE, 27 REBALANCE_IN_PROGRESS in PREPARING_REBALANCE —
    refreshing the deadline on every accepted answer. `leave(...)` removes by member
    id, by static group.instance.id (empty member id) or by a KIP-394 pending id,
    returning one result per identity (v3 top-level 0 + member 25/82; empty group id
    24 top-level). Removing a member resolves its own pending Join/Sync waiters with
    25, moves STABLE/COMPLETING_REBALANCE to PREPARING_REBALANCE (survivors rejoin;
    pending syncs get 27), completes a PREPARING_REBALANCE whose remaining members
    all rejoined, and empties the group (generation bump; `protocolType` retained,
    matching Kafka) when the last member goes. **No timer thread**: every public
    coordinator call first sweeps expired members (`expireExpiredMembers`) — in
    practice the surviving member's next Heartbeat drives it — and the sweep is
    deterministic under the test clock.
  - `broker/HeartbeatHandler` (key 12, v0–3): request group_id, generation_id,
    member_id, group_instance_id (v3+ nullable); response throttle (v1+), error.
  - `broker/LeaveGroupHandler` (key 13, v0–3): v0–2 single `member_id` (Kafka's
    response constructor flattens the lone member error to the top level, e.g. 25;
    throttle from v1), v3 batch `members[]` {member_id, group_instance_id nullable}
    with per-member responses. v4 is the first flexible version and v5 adds Reason,
    so the advertised cap is 0–3.
  - `broker/DescribeGroupsHandler` (key 15, v0–4): request groups[], include_authorized_operations
    (v3+); response throttle (v1+), per group error_code, group_id, group_state,
    protocol_type, protocol_data (selected assignor while STABLE), members[]
    {member_id, group_instance_id (v4+ nullable), client_id, client_host,
    member_metadata, member_assignment}, authorized_operations (v3+).
    `GroupCoordinator.describe(...)` feeds it: states Stable/CompletingRebalance/
    PreparingRebalance/Empty; unknown group → error 0 + "Dead" + empty strings/members;
    non-stable members carry empty metadata/assignment bytes; member metadata is the
    selected protocol's subscription bytes and assignment is the stored SyncGroup blob;
    an emptied group keeps protocol_type. authorized_operations is INT32_MIN (castle's
    no-ACL convention; 9093 returned 328 with include=true because its default
    authorizer grants all). All shapes pinned from 9093 probes on 29 Dec.
  - `GroupCoordinator.JoinRequest` now carries clientId/clientHost;
    `JoinGroupHandler.handle(version, body, state, clientId, clientHost)` (3-arg
    overload kept for tests) and `Server` passes the header's client id and the peer
    address (`InetAddress.toString()`, "/127.0.0.1") so describe's client_id/client_host
    match Kafka. Server dispatches keys 12/13/15. `SupportedApis` now advertises **15**
    APIs: added LeaveGroup 0–3 and DescribeGroups 0–4 to the 13 planned (both required
    by the Week 5 rows; PLAN's version-cap table is protected and untouched).
    `Header.apiName` learns DescribeGroups.
  - Tests: `HeartbeatHandlerTest` 6 (v0–3 shapes; NONE in STABLE and
    COMPLETING_REBALANCE; 27 in PREPARING_REBALANCE; errors 24/25/22/82 in Kafka's
    order; static fencing), `LeaveGroupHandlerTest` 7 (v3 member shape; v0–2 error
    flattening; unknown group/member; empty group id; survivor rebalance; pending
    KIP-394 id; v3 batch; static removal by instance id + fencing), `DescribeGroupsHandlerTest`
    6 (STABLE across v0–4; non-stable empty metadata/assignment; Dead/Empty; static
    instance id from v4; request order + auth ops; malformed count 42),
    `SessionExpiryTest` 5 (fake clock: heartbeat refresh past original deadline;
    dead follower swept on survivor's heartbeat; dead leader handover; expiry during
    PREPARING_REBALANCE completes with the rejoined member; last member expiry →
    Empty), `ApiVersionsHandlerTest` updated for 15 APIs and the new windows,
    `GroupTestSupport` shared wire builders.
  - Done-when via official client — `ConsumerHeartbeatIT` (failsafe): official
    KafkaConsumer on a 2-partition topic with session.timeout 6000 / heartbeat 1000
    polls 12 s across two session timeouts: member id, generation and assignment
    unchanged, no revoke/rebalance; `AdminClient.describeConsumerGroups` (DescribeGroups
    v4) reports STABLE, assignor range, one member with client id/host and both
    partitions; close sends LeaveGroup v3 → state EMPTY, 0 members.
- **Sun 10 Jan — two consumers, four partitions, kill one** —
  - `TwoConsumerKillIT` (2 tests, failsafe): two official KafkaConsumers on a
    4-partition topic reach a disjoint 2/2 split (AdminClient describe confirms 2
    members covering all four partitions). (a) Graceful close: B closes (LeaveGroup v3)
    and A rejoins a new generation with all four partitions; describe then shows 1
    member assigned all four. (b) `kill -9`: `harness/KillableConsumer` runs B in a
    child JVM and is SIGKILLed (no LeaveGroup); after the 6000 ms session expires, A's
    heartbeat gets 27, A rejoins, and takes all four partitions (generation bumped;
    describe shows 1 member). No partition is ever assigned to both consumers: the
    split is disjoint and the handover happens only after B has left/died.
- **CLI proof — Checkpoint 5:** castle on 9092 (scratch log dir, topic `castle-hb-demo`
  4 partitions), `kafka-console-consumer.sh --group castle-checkpoint5-group
  --from-beginning --timeout-ms 70000 --consumer-property session.timeout.ms=6000
  --consumer-property heartbeat.interval.ms=1000` ran 70 s: request log JoinGroup v5
  (79 then join) → SyncGroup v3 → recurring Heartbeat v3 (respBytes 6, error 0) every
  ~1 s, no rejoin before exit. While it ran: `kafka-consumer-groups.sh --describe
  --group castle-checkpoint5-group --state` → Stable, range, #MEMBERS 1;
  `--members --verbose` → CONSUMER-ID, HOST /127.0.0.1, CLIENT-ID console-consumer,
  #PARTITIONS 4, ASSIGNMENT (0,1,2,3). On exit its LeaveGroup v3 got respBytes 59;
  `--state` then printed "no active members" + Empty 0. (DescribeGroups carries no
  generation_id — the schema has none; generation is asserted via JoinGroup/SyncGroup
  and the coordinator. Default `--describe` with offset columns needs OffsetFetch,
  which is tomorrow night's row, and times out on it today.)
- **Verification:** `mvn -B clean verify` → **BUILD SUCCESS, 179 unit + 17 IT green**
  (46.9 s), `-Xlint:all -Werror` clean.

## Completed (Week 5 Mon 11 Jan docs + Week 6 Thu 14 Jan — built 30 Dec 21:00 cron)

- **W5 Mon 11 Jan — `docs/05-rebalance.md`** (259 lines, same style as docs/04): narrates a
  rebalance end to end — FindCoordinator → JoinGroup (v4+ KIP-394 79 → join) → pending
  JoinGroup waiters → completeRebalance (protocol vote, leader election, generation++) →
  SyncGroup (leader's opaque map relayed, followers wait) → STABLE Heartbeat / 27 in
  PREPARING → LeaveGroup/session expiry — with the ASCII diagram, the six-API version
  table, the error-code table (16/22/23/24/25/26/27/79/82), decisions worth defending
  (broker never assigns; deadline sweep not timer; rebalance vs session timeout; member
  validation before generation; KIP-394/static; vote rule; LeaveGroup v0–2 vs v3;
  DescribeGroups has no generation field), and the Checkpoint 5 evidence section.
- **W6 Thu 14 Jan — OffsetCommit v2–7 persisted to a `__consumer_offsets`-style log,
  OffsetFetch v1–5, resume across a broker restart** —
  - **Decision (resolves the tracker's Open Question): the offsets log is a real
    compacted record-batch log, not a private file format.** `storage/OffsetsLog` owns
    `<log.dirs>/__consumer_offsets-0/00000000000000000000.log`, a magic-2 record-batch
    log managed through `LogSegment` (same CRC-32C validation, torn-tail truncation,
    offset continuity and per-batch fsync as a topic partition; the index is derived
    state rebuilt on open). Entries are appended one record per batch and fsynced
    before `append` returns. **Compaction at startup** (`compact()`): replay, keep the
    last entry per key (byte-identical keys), and if anything was dropped rewrite the
    log through a temporary segment and atomically rename it over the live log (a crash
    before the rename leaves the old log intact; the stale index is deleted and
    rebuilt). One partition — single broker, no hashing needed. No background cleaner
    thread; the log is one record per key after a restart and grows again with new
    commits. `kafka-dump-log.sh --print-data-log` parses the file (verified 30 Dec:
    after two commits for the same key, 286 bytes / 2 batches → 143 bytes / 1 batch
    `isvalid: true`, `keySize 52 valueSize 22`).
  - `record/RecordBatchWriter` (src/main): the broker is the producer of its own
    internal topic (as Kafka's GroupMetadataManager is of `__consumer_offsets`), so it
    serialises those key/value records as magic-2 batches — producer-supplied batches
    are still stored verbatim and are never re-serialised. Header fields: baseOffset 0
    (patched by the log), lastOffsetDelta = n-1, baseTimestamp = maxTimestamp, producer
    id/epoch/sequence -1, attributes 0, varint record fields, CRC-32C over
    attributes..end.
  - `broker/OffsetStore`: the in-memory map (group, topic, partition) → committed
    offset/leaderEpoch/metadata/commitTimestamp, persisted through `OffsetsLog`. Key
    bytes = `string group_id | string topic | int32 partition`; value bytes = `int64
    offset | int32 leader_epoch | string metadata | int64 commit_timestamp` (castle's
    own internal layout; only castle reads it). `OffsetStore.open(logDir)` replays the
    log, decodes every entry (malformed entry = failed startup), then compacts; a
    commit appends + fsyncs before updating the map. Null metadata is normalised to
    "" (9093 stored null as ""). `BrokerState` opens it eagerly (constructor and
    `singleBroker` now `throws IOException`, `BrokerConfig.brokerState()` too) and
    closes it with the partition logs.
  - `broker/GroupCoordinator.validateOffsetCommit(groupId, generationId, memberId,
    groupInstanceId)`: Kafka's `validateOffsetCommit` + `doCommitOffsets` state gate,
    pinned on 9093 + Kafka 3.9 source (30 Dec): empty group id is legal for the offset
    APIs (no 24); an unknown group accepts generation < 0 (simple commit / admin
    client) and is registered as Empty, and rejects generation >= 0 with
    ILLEGAL_GENERATION (22); a known Empty group accepts a simple commit; a known
    non-empty group rejects a simple commit with UNKNOWN_MEMBER_ID (25); a member commit
    validates the static instance mapping (unmapped 25, another member's 82) and member
    id (25) BEFORE the generation (22); COMPLETING_REBALANCE answers 27
    REBALANCE_IN_PROGRESS; STABLE and PREPARING_REBALANCE accept and refresh the
    member's session deadline.
  - `broker/OffsetCommitHandler` (key 8, v2–7): group_id, generation_id, member_id,
    group_instance_id (v7+), retention_time_ms (v2–4, ignored since Kafka v5),
    topics[] { name, partitions[] { index, committed_offset, committed_leader_epoch
    (v6+), committed_metadata nullable } }; response throttle (v3+), topics[] {
    name, partitions[] { index, error } } — no top-level error. Error precedence per
    partition (KafkaApis then coordinator then store): unknown topic/partition → 3 and
    never passed to the coordinator (an all-invalid request does not register the
    group); then the single coordinator verdict applies to all remaining partitions;
    then metadata longer than 4096 characters (Kafka's default
    offset.metadata.max.bytes, compared as String length: 4096 ok, 4097 → 12) →
    OFFSET_METADATA_TOO_LARGE (12) without storing that partition (siblings still
    commit). New `protocol/ErrorCode` constant `OFFSET_METADATA_TOO_LARGE(12, false)`
    (pinned in ErrorCodeTest). Response keeps request topic/partition order (Kafka's
    own builder merges unknown-topic partitions first; order is not a contract).
  - `broker/OffsetFetchHandler` (key 9, v1–5): group_id, topics[] { name,
    partition_indexes[] } (nullable from v2: -1 = all committed partitions); response
    throttle (v3+), topics[] { name, partitions[] { index, committed_offset,
    committed_leader_epoch (v5+), metadata, error_code } }, top-level error (v2+,
    always 0 — one coordinator). Shapes pinned on 9093 (30 Dec): a requested
    partition with no commit → offset -1, epoch -1 (v5+), metadata "", error 0;
    null topics → only the group's committed topics/partitions (insertion order);
    unknown group → empty topics for null, the -1 echo for explicit; empty group id
    is an ordinary key (commits under "" are fetched back); topic existence is never
    validated; v1 has no throttle, no top-level error, no leader epoch.
  - `network/Server` dispatches keys 8 and 9 (advertised since Week 2: OffsetCommit
    2–7, OffsetFetch 1–5).
  - Tests: `OffsetCommitHandlerTest` 16 (all versions v2–7 parse/answer; null metadata;
    unknown topic/partition 3 + group not registered; mixed order; empty group id;
    malformed count → empty topics; simple commit registers Empty; gen>=0 unknown → 22;
    simple commit non-empty → 25; STABLE member commit; stale gen 22 / unknown member
    25 with member-before-generation; COMPLETING 27; PREPARING accepts + heartbeat
    refresh; static fencing 25/82/0; metadata boundary 4096/4097 and per-partition),
    `OffsetFetchHandlerTest` 8 (v1 shape; v2–5 guards; null topics; unknown group;
    empty group id; unknown topic echo; multi-topic order; v1 null topics),
    `OffsetsLogTest` 8 (append/replay, file is real CRC-valid magic-2 batches, reopen
    continues, compaction last-per-key + shrinks + temp dir gone, compaction no-op when
    unique, torn tail truncated, CRC-invalid tail truncated, null key refused),
    `RecordBatchWriterTest` 5 (round trip, single, null key/value, 300 records wide
    offsetDelta varints, empty refused), `OffsetResumeIT` 1 (official producer + two
    official consumers across a broker restart, AdminClient.listConsumerGroupOffsets
    via OffsetFetch v5), `OffsetTestSupport` shared wire builders. `InProcessCastle`
    gained `start(Path logDir)` (keeps the directory on close — the restart seam) and a
    public `deleteRecursively`. Existing handler test set-ups gained `throws Exception`
    for the now-checked BrokerState constructor.
  - Verification: `mvn -B clean verify` → **BUILD SUCCESS, 216 unit + 18 IT green**
    (~41 s), `-Xlint:all -Werror` clean.
  - **Done-when CLI proof** (castle on 9092 with a scratch log dir — no repo `data/`
    write; topic `castle-offsets-demo`, 10 records produced): console consumer group
    `castle-offsets-demo-group --from-beginning --max-messages 5` printed msg-1..msg-5
    (request log: OffsetFetch v5, ListOffsets v5, **OffsetCommit v7** respBytes 39);
    `kafka-consumer-groups.sh --describe --group castle-offsets-demo-group` (default
    table, now working) → `CURRENT-OFFSET 5  LOG-END-OFFSET 10  LAG 5`; castle stopped
    (SIGTERM) and restarted on the same data dir; the same group's consumer with
    `--from-beginning --max-messages 5` printed **msg-6..msg-10** (the committed offset
    wins over auto.offset.reset=earliest: resumed, not replayed); `--describe` → `10 /
    10 / 0`; second restart compacted the offsets log (286 → 143 bytes); dump:
    `kafka-dump-log.sh --print-data-log --files .../data/__consumer_offsets-0/00000000000000000000.log`
    → `baseOffset: 0 lastOffset: 0 count: 1 … magic: 2 … isvalid: true keySize: 52
    valueSize: 22` with the decoded key string `castle-offsets-demo-group` |
    `castle-offsets-demo`.
  - **Observed limitation (recorded as Open Question):** topic metadata is still
    in-memory (`TopicCatalog`). Immediately after a broker restart, before any client
    metadata request, `kafka-consumer-groups.sh --describe` failed in
    `getLogEndOffsets` with UnknownTopicOrPartition (Metadata has no such topic) —
    while OffsetFetch already answered the durable offset 5. The consumer's own
    Metadata request (`allow.auto.create.topics` default true) re-created the topic (1
    partition, matching the demo) and resume worked. Group membership/generation is not
    persisted either (deliberate: only offsets are durable); a group not yet re-joined
    describes as Dead while its offsets are intact.
  - 9093 raw-frame probes (reference Kafka 3.9, 30 Dec): OffsetCommit v2–7 shapes and
    errors (existing/missing topic, bad partition, empty group id accepted and stored,
    gen 5 unknown group → 22, metadata 4096/4097 → 0/12, null metadata → ""),
    OffsetFetch v1–5 shapes (committed, uncommitted, null topics, unknown/empty group,
    leader epoch only v5, throttle only v3+) and Kafka 3.9 `GroupCoordinator.scala` /
    `KafkaApis.scala` / `GroupMetadataManager.scala` read for validation order.
    Reference Kafka and castle were stopped afterwards (ports 9092/9093 closed).

## Completed (Week 6 Fri 15 Jan + Sat 16 Jan built 31 Dec 21:00 cron) — CHECKPOINT 6 GREEN

- **W6 Fri 15 Jan — group state-machine tests (`GroupStateMachineTest`, 7 tests)** —
  each test drives one observable transition of `GroupCoordinator`'s state machine and
  asserts `describe()`'s state before/after plus the transition's facts: EMPTY →
  COMPLETING_REBALANCE on the first join (KIP-394 79 → join, generation 1, leader is
  the joiner); COMPLETING_REBALANCE → STABLE on the leader's SyncGroup (opaque
  assignment stored byte-for-byte, protocolData "range"); STABLE →
  PREPARING_REBALANCE when a second member joins (its join is a pending `Delayed`;
  non-stable members carry empty metadata/assignment); PREPARING_REBALANCE →
  COMPLETING_REBALANCE when everyone rejoined (generation 2, old leader stays, leader
  sees both members, the follower's pending join answers with an empty member list);
  COMPLETING_REBALANCE → PREPARING_REBALANCE on a follower's SyncGroup timeout
  (`PendingSync.timeoutResult()` → 27); STABLE → EMPTY when the last member leaves
  (generation bumped, protocolType retained, old id/generation rejected); and STABLE
  → PREPARING_REBALANCE on follower session expiry (fake clock). Six directed state
  transitions + the expiry event; no main-code change needed. The row's "5
  applications sent" is Adhiraj's own work and not in Dumbledore's queue.
- **W6 Sat 16 Jan — harden the kill tests exposed** —
  - **Topic metadata survives a restart** (resolves the 30 Dec Open Question):
    `TopicCatalog.rebuild(logDir, defaultPartitions)` scans the
    `<log.dirs>/<topic>-<partition>/` directory names on startup and restores each
    topic's name and partition count (highest partition index + 1 — partitions 0 and 2
    → 3); names that are not `<name>-<int>`, regular files and internal `__` topics
    (`__consumer_offsets-0`) are skipped. Wired into `BrokerState.singleBroker`
    (default 1) and `BrokerConfig.brokerState()` (`num.partitions`). `TopicCatalogTest`
    4 (scan semantics + BrokerState reopen over the same dir). CLI proof: after
    SIGTERM + restart on the same scratch log dir, `kafka-topics.sh --list` printed
    `castle-restart-check` before any client metadata request and `kafka-get-offsets.sh`
    printed `castle-restart-check:0:10`. Limit recorded: a topic created with N
    partitions but written to fewer comes back with max-written-index + 1 (castle has
    no metadata log); documented in `TopicCatalog`'s javadoc.
  - **`OffsetsLog` compaction cleanup** (review MINOR): `rewrite` deletes a leftover
    `compaction/` temp dir before rebuilding (the crash-before-rename state), removes
    the temp dir in a `finally` on every outcome (the old code skipped the delete when
    the atomic move threw), and surfaces the move failure with a suppressed reopen
    failure. A package-private `OffsetsLog.Rename` seam lets the test make the move
    fail. `OffsetsLogTest` 10 (+2): a failed rename reopens the old log (3 entries,
    appends continue, temp dir gone, a later compact succeeds); a half-built temp dir
    from a crash before the rename is ignored on open and deleted by the next compact.
  - **`BrokerState` constructor closes `PartitionLogs` if `OffsetStore.open` throws**
    (review MINOR): closes the logs (suppressing a close failure) before rethrowing.
    `BrokerStateTest` 1: an unopenable offsets-log path (a directory where the `.log`
    file belongs) makes the constructor throw and the already-open partition log's
    channel is closed (append throws IOException).
  - **Kill-test hardening + Checkpoint 6 proof** — `TwoConsumerKillIT` (3 tests, +1):
    the kill-9 test now times kill → survivor assigned all four partitions and asserts
    the row's Done-when, **under 3× session timeout (18,000 ms)**: measured
    **5,880 / 6,832 ms** (targeted run) and **6,932 / 6,787 ms** (clean `mvn verify`).
    The new third test proves the full Checkpoint 6 claim: two consumers split 2/2; A
    alone reads 0–9 on every partition and commits 10; both consume and commit 10–19
    (AdminClient `listConsumerGroupOffsets` sees 20 on all four); B is SIGKILLed; A
    takes over B's two partitions at the committed offset 20 (rebalance 6,787 ms),
    reads fresh 20–24 on every partition, **never replays 10–19** which the dead member
    had committed (A's history for B's partitions is {0..9, 20..24} — 0..9 from before
    the split), and commits 25. `KillableConsumer` now commits each non-empty poll
    (manual commitSync), so the killed member's progress is durable; its stale
    "OffsetFetch is Week 6" comments (also in `TwoConsumerKillIT`) are gone.
- **Verification:** `mvn -B clean verify` → **BUILD SUCCESS, 230 unit + 19 IT green**
  (53.5 s), `-Xlint:all -Werror` clean. `TwoConsumerKillIT` printed
  `kill-to-reassignment: 6932 ms` and `(resume scenario): 6787 ms` against the 18000 ms
  budget.
- **Checkpoint 6 GREEN** — two official consumers share partitions, survive one being
  killed, resume from committed offsets (unit + IT evidence and the CLI restart proof
  above). Earliest resume-ready date was Checkpoint 4 (27 Dec).

## Completed (Week 6 Sun 17 Jan README v1 + Mon 18 Jan docs update — built 1 Jan 21:00 cron, docs-only)

- **W6 Sun 17 Jan — README v1** — `README.md` rewritten from the 9-line placeholder
  into the product page for the Week-6 build:
  - **What it is**: a Kafka-compatible broker written from the wire protocol up in
    Java 21 whose only client is the official `kafka-clients` 3.9 (producer,
    consumer, admin, CLI tools); the four-sentence design thesis (never parses a
    record; never assigns partitions; replica = consumer with a broker id;
    `acks=all` is about the high watermark and the ISR — the last two are W7–8);
    status line (Weeks 1–6, Checkpoints 1–6, 230 unit + 19 IT green).
  - **Quick start (5 minutes)**: prerequisites (JDK 21 + Maven; Kafka 3.9 CLI tools
    for the client commands, install pointer to docs/dev-setup.md); `mvn verify`,
    `mvn -q compile && java -cp target/classes com.castle.Broker`; official-CLI
    demo — `kafka-topics.sh --create` → console producer (10 records) → console
    consumer `--from-beginning --max-messages 10` → group consumer (`--group
    quickstart-group --max-messages 5`) → `kafka-consumer-groups.sh --describe`
    (CURRENT-OFFSET 5, LOG-END-OFFSET 10, LAG 5) → `kafka-dump-log.sh`
    (`isvalid: true`, `magic: 2`, ten payloads); config section (`server.properties`
    keys, config-file argument, `-Dcastle.*` overrides, 9092 castle / 9093 oracle).
  - **What works**: the coverage matrix — 15-API table (key, versions, client path
    and what is verified) and a broker-feature table (storage, crash recovery, read
    path, metadata, consumer groups, committed offsets, kill/rebalance, lifecycle,
    build) naming the test classes per row; the `mvn verify` summary and IT list;
    **What is not built yet** (replication W7–8, benchmarks/packaging W9) and the
    known single-broker limits; **Deliberate scope cuts**, each with what it would
    take; repository layout; docs index (`00`–`06`, dev-setup, week1-review).
  - **Verified live from the README's own commands** (castle on 9092 with a scratch
    `server.properties`, no repo `data/` write): create → `Created topic quickstart.`;
    10-record produce → consumer prints message-1..10 + `Processed a total of 10
    messages`; group consumer 5 → describe 5/10/5; `kafka-dump-log.sh` →
    `baseOffset: 0 lastOffset: 9 count: 10 … magic: 2 … isvalid: true`, payloads
    message-1..10; SIGTERM → restart on the same dir → `kafka-topics.sh --list` →
    `quickstart`; group consumer `--from-beginning --max-messages 5` →
    **message-6..message-10** (resumed from committed offset 5). The row's
    two-consumer demo video is Adhiraj's own.

- **W6 Mon 18 Jan — docs update** — the docs set is current as of Week 6:
  - **New `docs/06-offsets.md`** — the missing Week 6 design chapter in the 04/05
    style: OffsetCommit v2–7 → validation order (KafkaApis → coordinator → store) →
    `OffsetStore` → `__consumer_offsets-0` real magic-2 record-batch log (fsync
    before ack, startup replay + compaction via temp segment + atomic rename) →
    OffsetFetch v1–5; request/window table; error table 3/12/22/25/27/82; decisions
    worth defending (real log not a private format; startup compaction not a cleaner
    thread; castle's own key/value layout; only offsets durable, membership in
    memory; OffsetCommit precedence and OffsetFetch shapes pinned on 9093);
    Checkpoint 6 evidence (unit counts, `OffsetResumeIT`, `TwoConsumerKillIT` timing
    and no-replay assertion, the CLI transcript, 286→143 byte compaction).
  - **`docs/00-mental-model.md`** expanded from 5 rough lines to the 40-line intro
    chapter — the four jobs; castle's single-broker scope today; "Why a log, not a
    queue" (replayability, consumer-owned position, efficiency); where docs 01–06
    write each subsystem down. Folds in the 2-line `docs/01-why-log-over-queue.md`
    from 9 Dec, which is **deleted** — resolves the two-`01-` numbering clash
    flagged 21 Dec.
  - `docs/05-rebalance.md`: "Offsets stay a separate concern (Week 6)." now points
    at `docs/06-offsets.md`. `docs/dev-setup.md`: "Hands-on with castle" points at
    the README quick start and the config-file argument.
  - Doc numbering: `06` is now the offsets chapter, so the W7 Mon 25 Jan row's
    planned `docs/06-replication.md` becomes `docs/07-replication.md` when built.
  - The 00/05/dev-setup edits were delegated to Snape and verified by reading the
    diff; README and 06-offsets written directly.
- **Verification:** `mvn -B clean verify` → **BUILD SUCCESS, 230 unit + 19 IT green**
  (51.6 s baseline, 49.8 s after the doc edits), `-Xlint:all -Werror` clean
  (docs-only change, no test count change).

## Completed (Week 7 — rows Thu 21 Jan + Fri 22 Jan built 2 Jan 21:00 cron)

- **W7 Thu 21 Jan — multi-broker process model + Metadata returns all brokers, leader and replica list** —
  - **Static cluster config: `cluster.properties`** (repo root, gitignored runtime logs
    in `cluster-data/`): `cluster.id`, `log.dirs` (root; broker N's logs are
    `<log.dirs>/broker-N`), `num.partitions`, `controller`, `broker.<id>=host:port`, and
    `topic.<name>.partitions` + `topic.<name>.replicas.<p>=leader,replica,...` (leader
    first; a declared partition with no replicas line, or a topic not declared at all,
    defaults to a single replica on the controller). PLAN's Week 7 scope decision — no
    controller, no leader election; the file IS the assignment. Shipped file: 3 brokers
    9092/9094/9095, `castle-repl-demo` 2 partitions, replicas.0=[1,2],
    replicas.1=[1,2,3].
  - `config/ClusterConfig` (parse + validation: broker ids/ports, controller must be a
    broker, replica ids exist / no duplicates / partition in range, replicas require a
    partitions line, malformed `broker.`/`topic.` keys rejected, unknown top-level keys
    reported+ignored) → `topology()` (one `ClusterTopology` for every broker) and
    `brokerState(id)` (per-broker identity, log dir, static topics seeded into the
    catalog, shared topology). `ClusterConfigTest` 9.
  - `broker/ClusterTopology`: nodes sorted by id, controller, `assignment(topic, p)`
    (explicit or the controller-only default), `leads(brokerId, topic, p)`,
    `followedBy(brokerId)` (explicit assignments where the broker is a non-leader
    replica); `Assignment.isr()` = the replica list until W7 Sat 23 Jan. `ClusterTopologyTest` 3.
  - `BrokerState` gained `topology()` (7-arg constructor; the old 6-arg constructor
    delegates to `ClusterTopology.single(nodeId, host, port)`, so every single-broker
    test and `BrokerConfig.brokerState()` is byte-for-byte unchanged).
  - `MetadataHandler` answers from the topology: brokers array = every node (id, host,
    port, rack null), controller = `topology().controllerId()`, per partition leader /
    replicas (leader first) / isr, offline_replicas []. Single-broker output identical
    to before. `MetadataHandlerTest` +1 (multi-broker: 3 brokers, controller 1,
    partition 0 leader 1 replicas [1,2], partition 1 leader 2 replicas [2,3], answered
    by follower broker 2).
  - **Leadership**: `ProduceHandler` and `FetchHandler` answer
    **NOT_LEADER_OR_FOLLOWER (6, retriable — flag pinned via kafka-clients)** for a
    partition this broker does not lead, before record validation / log access — a
    non-leader never opens or creates the partition log (asserted). Error shape
    (baseOffset -1 / logStart -1 / HW/LSO/log-start -1, aborted -1) noted as not
    9093-probed: a single reference broker cannot be a non-leader. `ErrorCode` + 6,
    `ErrorCodeTest` updated. `ProduceHandlerTest` +1, `FetchHandlerTest` +2 (replica
    fetch served; non-leader consumer + replica fetch → 6).
  - **One command, three brokers: `com.castle.Cluster`** — `java -cp target/classes
    com.castle.Cluster [cluster.properties]` starts every broker in the file in one
    JVM: each its own `BrokerState`, `Server` on its own port, accept-loop thread, and
    `ReplicaFetcher` (started after every port is bound); idempotent graceful shutdown
    (fetchers → servers → logs) on Ctrl-C/SIGTERM. Accessors `bootstrap()`,
    `state(id)`, `port(id)` for tests. `Broker.main` now also starts/stops a
    `ReplicaFetcher` (a no-op with no followed partitions).
  - `CreateTopicsHandler` rf message reworded (replica assignment is static; rf must
    be 1) — code unchanged, `CreateTopicsHandlerTest` green.
- **W7 Fri 22 Jan — follower fetcher thread per replica (`replica_id` set)** —
  - `replica/FollowerConnection` — the broker as a Fetch client: builds the Fetch v11
    request body in schema order (`replica_id` = follower node id, max_wait_ms,
    min_bytes 1, max_bytes, isolation 0, session 0/0, topics/partitions with
    partition_index, current_leader_epoch -1, fetch_offset, log_start_offset -1,
    partition_max_bytes; forgotten [] and rack_id ""), frames it with
    `RequestFrame.encode(Header, body)` (new: `Header.writeTo(ByteWriter)` + frame
    encoder — the mirror of `Header.parse`/`RequestFrame.read`, `RequestFrameTest` +1),
    checks the correlation echo, parses the v11 response (throttle, error, session,
    partitions: index, error, HW, LSO, log_start, aborted_transactions entries skipped,
    preferred_read_replica, records length + bytes; asserts no unread bytes left).
    `FollowerConnectionTest` 3 (scripted leader socket for the request shape; response
    parse incl. aborted entries and null records; malformed responses rejected).
  - `replica/ReplicaFetcher` — **one thread per follower broker** (`replica-fetcher-<id>`,
    platform daemon; starts only when `topology.followedBy(nodeId)` is non-empty — a
    single broker starts none): all followed partitions grouped by leader, one Fetch
    per leader from each partition's local log end offset, long-polling (`max_wait_ms`
    500 — the leader's delayed fetch wakes the follower on append instead of a sleep);
    returned records are split into batches by `batchLength` (`RecordBatch.parse`) and
    appended verbatim to the local `PartitionLog` (baseOffset assigned = leader's while
    in sync; CRC excludes baseOffset so it still verifies). A partition error throws
    from the round → the run loop logs the failure once, closes connections, retries
    after 200 ms (no spin; truncation handling is W8's row). `ReplicaFetcherTest` 2
    (batch splitting; full round against an in-process leader — byte-identical logs).
  - Leader side: `FetchHandler` parses and carries `replica_id`; a replica fetch is
    the consumer request with that one field changed (HW = LEO still, so the caps
    coincide until W7 Sun 24 Jan).
  - **`ReplicationIT` (failsafe, 1 test)** — the row's done-when through the official
    clients: three brokers from one config (repl-it-0 [1,2], repl-it-1 [1,2,3], broker
    1 leading both); AdminClient describeTopics via a follower-only bootstrap → leader
    + replica/ISR lists; official producer bootstrapped to follower broker 2 sends
    100 records per partition (acks=all); followers catch up to offset 100 and their
    `.log` files are byte-identical to the leader's (`assertArrayEquals`); official
    consumer reads all 200 back.
- **Verification:** `mvn -B clean verify` → **BUILD SUCCESS, 252 unit + 20 IT green**
  (43.1 s), `-Xlint:all -Werror` clean. CLI proof (scratch cluster config, ports
  9092/9094/9095, scratch log dir — no repo `cluster-data/` write):
  `java -cp target/classes com.castle.Cluster <cfg>` → 3 ports bound, banners
  `broker 2 follower fetcher: castle-repl-demo-0 <- broker 1, castle-repl-demo-1 <- broker 1`
  and `broker 3 follower fetcher: castle-repl-demo-1 <- broker 1`;
  `kafka-topics.sh --bootstrap-server 127.0.0.1:9094 --list` → `castle-repl-demo`
  (`--describe` still fails on unsupported DESCRIBE_CONFIGS — unchanged since 31 Dec);
  console producer bootstrapped to follower 9094 wrote 100 + 100 + 60 keyed records →
  `kafka-get-offsets.sh` from 9094: `0:232`, `1:28`; broker-1/broker-2 p0 logs
  `cmp`-identical (3583 B) and broker-1/2/3 p1 logs identical (607 B);
  `kafka-dump-log.sh --print-data-log` on follower logs → `isvalid: true`, magic 2,
  baseOffsets 0/100/200 (p0) and 0 (p1); console consumer from 9094 printed
  msg-1..msg-5 (p0) and keyed-2..keyed-4 (p1); cluster log shows `castle-follower-2`
  / `castle-follower-3` Fetch v11 wakes with data (respBytes 1509/1617/727/817,
  durMs 268/22/139/0; 685 durMs 449) and 500 ms empty polls otherwise. SIGTERM →
  ports closed. Reference Kafka 9093 was not needed and not started.
- **Checkpoint 7 not yet claimed** — due Sun 3 Jan (W7 Sat 23 Jan ISR tracking + W7 Sun
  24 Jan acks=all groundwork).

## In Progress

- Nothing in flight. Tonight's rows (W7 Thu 21 Jan + Fri 22 Jan) await Bellatrix's
  review and push (22:00 review).

## Next Up

- **Sun 3 Jan — W7 Sat 23 Jan (ISR tracking by recency, `replica.lag.time.max.ms`
  equivalent) + W7 Sun 24 Jan (acks=all groundwork: hold the response until HW passes
  the record) → Checkpoint 7.**
- Then Mon 4 Jan — W7 Mon 25 Jan (`docs/07-replication.md` — row names
  `docs/06-replication.md`; 06 is offsets since 1 Jan) + W8 Thu 28 Jan (truncate-to-HW
  on follower rejoin + min ISR enforcement).
- Known seams the next rows pick up: `ClusterTopology.Assignment.isr()` returns the
  replica list (no recency tracking yet); `FetchHandler` serves the follower to LEO
  and the consumer to LEO (HW = LEO); `ReplicaFetcher` throws on OFFSET_OUT_OF_RANGE
  and retries (truncation on rejoin is W8 Thu 28 Jan); `ProduceHandler` acks=all still
  waits on the leader's `durableOffset`, not the HW.
- README v1 is the living product page: replication sections join it in W8's rows,
  benchmark tables and the failure graph in W9 (`README numbers`).

## Open Questions

- **Observed 2 Jan (cluster mode — static assignment limits, by design):** a topic
  created via CreateTopics or Metadata auto-create exists only in the catalog of the
  broker that received the request — with no controller there is no metadata
  propagation. Replicated topics are declared in `cluster.properties` (seeded into
  every broker's catalog at startup); a topic not in the file defaults to a single
  replica on the controller. Also unchanged: `kafka-topics.sh --describe` fails on
  unsupported DESCRIBE_CONFIGS (castle does not advertise it — the PLAN version-cap
  table has no DescribeConfigs), so the leader/replica list is proven through
  AdminClient describeTopics (`ReplicationIT`) and the log/offset tools rather than
  `--describe`.
- ~~**Topic metadata did not survive a restart (observed 30 Dec)**~~ **Resolved 31 Dec**
  (W6 Sat 16 Jan harden): `TopicCatalog.rebuild(logDir, defaultPartitions)` restores
  each topic's name + partition count from the `<topic>-<partition>/` directory names
  at startup (`BrokerState.singleBroker`, `BrokerConfig.brokerState()`).
  `kafka-topics.sh --list` and `kafka-get-offsets.sh` work immediately after a restart
  with no client Metadata auto-create. Remaining limits, recorded honestly: the
  partition count is the highest partition index with a directory + 1 (castle has no
  metadata log, so partitions a topic was created with but nobody wrote to are
  invisible after a restart); and group membership is still in-memory — right after a
  restart `kafka-consumer-groups.sh --describe` reports the group as not existing
  (DescribeGroups Dead) until a consumer rejoins, although the committed offsets are
  intact and OffsetFetch answers them (a fresh consumer resumes at the committed
  offset). Internal `__` topics (`__consumer_offsets-0`) are excluded from the catalog.
- ~~Exact fsync default~~ **Resolved 27 Dec**: per batch, documented under Architecture Decisions and docs/03-write-path.md.
- **Observed 26 Dec (not tonight's row):** raw comparing castle's stored batch against reference Kafka 3.9, the batch header's `partitionLeaderEpoch` bytes differ — castle stores the producer's `-1` verbatim, Kafka 3.9's copy shows `0`. Castle never rewrites this field (it owns only baseOffset); check whether any tooling or later replication row needs the leader epoch stamped on append.

## Architecture Decisions

- **The static cluster config is the assignment authority; one JVM runs the whole
  cluster from one command** (2 Jan, W7 Thu 21 Jan). `cluster.properties` declares
  brokers (`broker.<id>=host:port`), `controller` (default: lowest broker id), and each
  declared topic's `partitions` + per-partition `replicas.<p>=leader,replica,...`
  (first id is the leader; missing → single replica on the controller, same default
  for undeclared topics). PLAN's Week 7 scope decision is no controller and no leader
  election; every broker reads the same file into a `ClusterTopology`, so all of them
  answer Metadata identically (all nodes, controller, leader, replica list, ISR =
  replica list until W7 Sat 23 Jan) with no metadata log. `com.castle.Cluster` starts
  every broker in the file in one JVM — each its own `BrokerState`, port, log dir
  `<log.dirs>/broker-<id>`, accept loop and fetcher thread — and the brokers share
  nothing but the config; clients reach them over real TCP. Single-broker state keeps
  the old constructor by delegating to `ClusterTopology.single(...)`, so its Metadata
  bytes are unchanged. Leadership is enforced at the handlers: a broker that does not
  lead a partition answers NOT_LEADER_OR_FOLLOWER (6, retriable) for produce and fetch
  without touching the log — the official client refreshes Metadata and retries at the
  leader. Trade-off accepted: CreateTopics / auto-create only touch the broker that
  received the request (no controller to propagate metadata); replicated topics are
  declared in the config file.

- **A follower is a consumer with a broker id: one `ReplicaFetcher` thread per follower
  broker** (2 Jan, W7 Fri 22 Jan). Each follower broker runs a `replica-fetcher-<id>`
  thread (none when `topology.followedBy(nodeId)` is empty, i.e. every single-broker
  config). One thread asks all followed partitions from their leader(s) in a single
  Fetch v11 request per leader with `replica_id` = the follower's node id and
  `fetch_offset` = its local log end offset; `max_wait_ms` 500 makes the leader's
  delayed fetch wake the follower on append (min_bytes 1), so tracking is event-driven
  without a sleep. Returned batches are appended verbatim after splitting by
  `batchLength` (the local `PartitionLog` assigns baseOffset = leader's while in sync;
  the CRC excludes baseOffset so it still verifies) — follower log files are
  byte-identical to the leader's. The request side reuses the protocol package:
  `Header.writeTo(ByteWriter)` and `RequestFrame.encode(Header, body)` mirror the
  server's parse/read; `FollowerConnection` parses the v11 response and rejects
  truncated or trailing-byte bodies. A partition error fails the round: log once,
  close, retry after 200 ms (OFFSET_OUT_OF_RANGE truncation is W8 Thu 28 Jan).
  `FetchHandler` parses and carries `replica_id`; while HW = LEO the follower and
  consumer caps coincide, and W7 Sun 24 Jan splits them.

- **Docs numbering is subsystem order; the README is the product page** (1 Jan, W6
  docs update). `docs/` design chapters run `00` mental model, `01` protocol codec,
  `02` record batch, `03` write path, `04` read path, `05` rebalance, `06` offsets —
  `01-why-log-over-queue.md` was folded into `00-mental-model.md` and removed (the
  numbering clash fixed). The W7 Mon 25 Jan row's planned `docs/06-replication.md`
  therefore becomes `docs/07-replication.md`. README v1 covers what it is, how to
  run (verified live), what works (coverage matrix + feature table), what is not
  built yet and the deliberate scope cuts; benchmark tables and replication
  sections join it in their scheduled rows. Tonight's change was docs-only: no
  code, no test counts moved.

- **The offsets log is a real compacted record-batch log, compacted at startup** (30 Dec;
  resolved the Week 5 open question against a private append-only file). `storage/OffsetsLog`
  keeps `<log.dirs>/__consumer_offsets-0/00000000000000000000.log` as magic-2 record
  batches managed through `LogSegment` — the same CRC-32C validation, torn-tail truncation
  and per-batch fsync as a topic partition — so the recovery walk and the dump tooling
  work on it unchanged (`kafka-dump-log.sh` reads it: `magic: 2`, `isvalid: true`).
  Records are written by `record/RecordBatchWriter` in src/main because the broker is the
  producer of its own internal topic (Kafka's GroupMetadataManager is the producer of
  `__consumer_offsets`); producer batches are still stored verbatim and never
  re-serialised. Key bytes: `string group | string topic | int32 partition`; value bytes:
  `int64 offset | int32 leader_epoch | string metadata | int64 commit_timestamp`
  (`broker/OffsetStore` owns the meaning; null metadata is stored as ""). One partition
  (single broker; Kafka hashes across 50). Every commit appends one fsynced batch before
  it is acknowledged. **Compaction:** `OffsetsLog.compact()` runs at startup — replay,
  keep the last entry per key, and only if a duplicate was dropped rewrite the log via a
  temporary segment and one atomic rename over the old file (crash before rename = old
  log intact; stale index deleted and rebuilt). No background cleaner thread; the log is
  one record per key after a restart and grows until the next one. Trade-off accepted:
  intra-run the log grows per commit, not per key.

- **Topic metadata is rebuilt from the partition-directory names at startup** (31 Dec,
  harden). `TopicCatalog.rebuild(logDir, defaultPartitions)` scans
  `<log.dirs>/<topic>-<partition>/` directories: the topic name is everything before the
  last dash, the partition count is the highest partition index seen + 1. Kafka persists
  topic metadata in its metadata log; castle's durable record of a topic is the partition
  directories it already writes. Skipped: names whose suffix is not a non-negative
  integer, regular files, and topics starting with `__` (the internal offsets log).
  Trade-off: a partition index nobody wrote to leaves no directory, so a topic created
  with N partitions comes back with max-written-index + 1 after a restart. Wired into
  `BrokerState.singleBroker` and `BrokerConfig.brokerState()`. Group membership stays
  in memory: right after a restart DescribeGroups reports the group Dead (the CLI says
  it does not exist) until a consumer rejoins, while OffsetFetch already answers the
  committed offsets.

- **Compaction temp state is scratch in every outcome; startup owns its resources on
  failure** (31 Dec, harden). `OffsetsLog.rewrite` deletes a leftover `compaction/`
  directory before rebuilding and always removes it in a `finally` (the old code skipped
  the delete when the atomic rename threw); a failed rename reopens the old log and
  surfaces the failure, with any reopen failure suppressed. `BrokerState`'s constructor
  closes the `PartitionLogs` if `OffsetStore.open` throws so a failed start leaks no
  file channels. `OffsetsLog` carries a package-private `Rename` seam so a test can
  make the move fail.

- **A rebalance after a member is killed must finish in under 3× session timeout**
  (31 Dec, W6 Sat 16 Jan Done-when). Measured from the kill to the survivor's
  `onPartitionsAssigned` for all four partitions: 5.9–6.9 s against the 18 s budget for
  session.timeout.ms=6000 / heartbeat 1000 (the survivor's next heartbeat sweeps the
  expired member, then rejoin + sync take one round trip). Asserted in
  `TwoConsumerKillIT` for both kill scenarios. The survivor resumes the dead member's
  partitions from its committed offsets through OffsetFetch and never replays the
  committed range (the new kill/resume test asserts offsets 10–19 are never seen again).

- **OffsetCommit/OffsetFetch follow Kafka's validation and shapes, probed on 9093** (30
  Dec). `GroupCoordinator.validateOffsetCommit` mirrors Kafka's `validateOffsetCommit` +
  `doCommitOffsets` state gate: empty group id is legal for the offset APIs (no 24); an
  unknown group accepts a commit with generation < 0 (simple consumer/admin) and is
  registered as Empty, and rejects generation >= 0 with ILLEGAL_GENERATION (22); a known
  Empty group accepts a simple commit; a non-empty group rejects one with
  UNKNOWN_MEMBER_ID (25); a member commit checks the static instance mapping (25/82)
  and member id (25) BEFORE the generation (22); COMPLETING_REBALANCE answers 27; STABLE
  and PREPARING_REBALANCE accept and refresh the session deadline. `OffsetCommitHandler`
  (key 8, v2–7) keeps Kafka's error precedence per partition: unknown topic/partition
  (3, rejected before the coordinator so an all-invalid request never registers the
  group) → the coordinator verdict → metadata over 4096 characters (12
  OFFSET_METADATA_TOO_LARGE; Kafka compares String length; 4096 accepted) → stored.
  `OffsetFetchHandler` (key 9, v1–5) answers uncommitted partitions as
  `(-1, -1, "", 0)`, null topics (v2+) as only the group's committed partitions,
  unknown groups as empty / the -1 echo, never validates topic existence, and guards
  throttle (v3+), leader epoch (v5+) and the top-level error (v2+, always 0). Response
  topic order is request order (Kafka's own merge order is an artifact, not contract).
  Only offsets are durable: membership, generation and assignment stay in memory, so a
  group that has not re-joined after a restart describes as Dead while its offsets are
  intact.

- **Every group key resolves to this broker; transaction lookups do not** (28 Dec).
  `FindCoordinator v0–2`: key_type 0 (group) → error 0, node 1, this broker's host/port,
  error_message the literal `"NONE"` from v1 (Kafka's Errors.NONE message, pinned on
  9093); key_type 1 (transaction) → NOT_COORDINATOR (16) with node -1 / host "" / port
  -1 — transactions are out of scope and castle has no transaction coordinator, the same
  answer InitProducerId gives for a non-null transactional id; any other key_type →
  INVALID_REQUEST (42) with Kafka's generic message (9093 probe: 42 for key_type 7).
  An empty group key still resolves (9093 answered 0 for it).

- **JoinGroup uses KIP-394's two-request handshake from v4** (28 Dec). A dynamic member
  joining with an empty member id gets MEMBER_ID_REQUIRED (79), generation -1, empty
  protocol/leader/members and a generated member id (`member-<uuid>`, opaque); the
  rejoin with that id becomes the member. v0–3 join in one step. v5 static membership
  (group_instance_id) joins in one step because the identity is the instance id; a
  fresh instance id replaces the previous member with that id, and a member id carrying
  another member's instance id gets FENCED_INSTANCE_ID (82). Session timeout is checked
  against Kafka's default 6000–1800000 ms (26 when outside) — castle has no group.min/
  max.session.timeout config yet.

- **Group rebalance is the classic state machine with delayed JoinGroup responses**
  (28 Dec). `EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE`. A new member,
  a leader rejoin or changed metadata starts a rebalance in which every member must
  rejoin; while members are missing, a join stays pending as a `DelayedResponse` bounded
  by the group's rebalance timeout (max over members), and a completing member answers
  immediately and wakes the waiters. On timeout, members that never rejoined are dropped
  and the rebalance completes with the ones that did (or the group goes EMPTY with a
  generation bump). Protocol selection is Kafka's vote rule: candidates are the protocol
  names every member offers, each member votes for its first common one, the most votes
  wins (ties to the earliest member's vote). The old leader stays leader if it rejoined,
  else the first rejoined member leads. The leader's JoinGroup response carries every
  member's metadata for the SELECTED protocol; followers get an empty members list.

- **SyncGroup is an opaque relay** (28 Dec). In COMPLETING_REBALANCE the leader's
  SyncGroup carries the assignment map (member id → bytes); castle stores each member's
  bytes unchanged, fills members missing from the map with an empty blob like Kafka, moves
  to STABLE and answers waiting followers through `DelayedResponse`s. A follower's
  SyncGroup that arrives before the leader's waits; on its timeout the group goes back to
  PREPARING_REBALANCE and waiters get REBALANCE_IN_PROGRESS (27). Validation order matches
  9093 probes: unknown member/group (25) before generation (22); empty group id → 24;
  PREPARING_REBALANCE → 27; STABLE re-sync returns the stored bytes. Error responses
  carry a zero-length assignment bytes field (pinned on 9093).

- **Session expiry is a sweep at the head of every coordinator call, not a timer
  thread** (29 Dec). Kafka schedules a heartbeat-expiration timer per member; castle
  keeps an injectable nanosecond clock (`LongSupplier`, default `System::nanoTime`) and
  each public coordinator entry (`join`, `sync`, `heartbeat`, `leave`, `describe`)
  first removes members whose session deadline passed. In practice the surviving
  members' Heartbeat traffic drives the sweep (the dead member is removed during the
  survivor's next heartbeat, which then answers 27 and triggers the rejoin); an
  explicit describe/leave/join also sees the removal. Every accepted Heartbeat — NONE
  in STABLE/COMPLETING_REBALANCE and 27 in PREPARING_REBALANCE — refreshes the
  deadline, as does a JoinGroup and a completed SyncGroup. A member's deadline is
  `sessionTimeoutMs` from its own JoinGroup; removal resolves that member's own
  pending Join/Sync waiters with 25, then STABLE/COMPLETING → PREPARING_REBALANCE
  (survivors rejoin), PREPARING → completes when all remaining members rejoined, and
  empty → EMPTY (generation bumped; protocolType retained). Deterministic under the
  fake clock (`SessionExpiryTest`).

- **Heartbeat validation order and answers match Kafka 3.9** (pinned on 9093, 29 Dec).
  Empty group id → 24; unknown group → 25; a static group.instance_id check comes
  before the member check (unmapped instance 25, another member's instance 82); unknown
  member → 25; stale generation → 22; then by state: STABLE and COMPLETING_REBALANCE →
  NONE (consumers may heartbeat between JoinGroup and SyncGroup — this must not be 27),
  PREPARING_REBALANCE → 27. All accepted answers refresh the session deadline.

- **LeaveGroup v0–3: old versions flatten the single member error; v3 carries a batch**
  (pinned on 9093, 29 Dec). v0–2 request has one member_id and its response has only
  throttle (v1+) + error_code — Kafka's response constructor moves the lone member's
  error to the top level (unknown member → 25 at top level). v3 is the batch identity
  form: members[] {member_id, group_instance_id nullable}; top-level error is 0 for any
  existing group and each member gets its own 0/25/82, an empty group id is top-level
  24 with zero members, and an unknown group answers top-level 0 with member 25s. v3
  also removes a static member administratively by group_instance_id with an empty
  member id, and removes KIP-394 pending ids. Removing a member from STABLE/COMPLETING
  starts a rebalance; the last one empties the group; protocolType stays on Empty.

- **DescribeGroups mirrors Kafka's shape; the schema has no generation_id** (pinned on
  9093, 29 Dec). State strings are Stable / CompletingRebalance / PreparingRebalance /
  Empty; an unknown group is error 0 with state "Dead" and empty strings/members; an
  emptied group keeps protocolType. While STABLE, members carry client_id (JoinGroup
  request header), client_host (peer address via InetAddress.toString(), "/127.0.0.1"),
  member_metadata (selected protocol's subscription bytes) and member_assignment
  (stored SyncGroup blob); in every other state member_metadata/assignment are empty
  and protocol_data is "". group_instance_id enters members at v4; authorized_operations
  (v3+) is INT32_MIN — castle has no ACLs, same convention as Metadata (9093 returned
  328 when include_authorized_operations=true because its default authorizer permits
  everything). The row's "describe shows members, generation, assignment" is satisfied
  as far as the schema allows: members + assignment + state/assignor in the CLI;
  generation is not a DescribeGroups field (asserted through JoinGroup/SyncGroup and
  the coordinator instead).

- **LeaveGroup and DescribeGroups join the advertised list (15 APIs, not 13)** (29 Dec).
  PLAN's version-cap table lists 13 APIs and omits both, but the Week 5 rows require
  LeaveGroup (consumer close / killed-member tests) and DescribeGroups (`kafka-consumer-groups.sh
  --describe`). Advertised: LeaveGroup 0–3 (v4 is the first flexible version, v5 adds
  the per-member Reason field) and DescribeGroups 0–4 (v5 is flexible from
  `DescribeGroupsRequest.json`/`DescribeGroupsResponse.json`). PLAN.md is protected and
  untouched; project-overview's "13 APIs" goal was updated to 15 with the same reason.

- **Fetch is sessionless: `session_id` is always 0** (resolved 26 Dec). KIP-227 fetch sessions are
  an explicit cut (project-overview: "fetch sessions … out of scope"). A response with session_id
  0 is the protocol's "no session" answer — the client clears its session state and keeps sending
  full fetch requests (verified with the official KafkaConsumer and `ConsumerIT`). Any session_id
  the client sends is read and ignored.

- **High watermark = LEO and last_stable_offset = LEO** (26 Dec). One broker, no replicas, no
  transactions: every stored batch is immediately committed and read-uncommitted and
  read-committed see the same log. `high_watermark` and `last_stable_offset` in the Fetch response
  are the partition's nextOffset; `log_start_offset` is its firstOffset. Week 7 replaces HW with
  the real high watermark without changing the handler's shape.

- **Fetch responses carry records as file slices, not heap copies (zero-copy send)** (resolved
  26 Dec). `PartitionLog.readRange(offset, maxBytes, highWatermark)` returns a `LogRange`: the byte
  count plus `Slice(channel, position, length)` runs coalesced per segment, computed under the
  partition monitor with header-only scans (`RecordBatch.readSummary`). `FetchHandler` builds a
  `protocol.ResponseBody` — byte parts for fields + file parts for records — and `ResponseFrame`
  writes to a `WritableByteChannel`; `FileChannel.transferTo` to a blocking `SocketChannel` is
  `sendfile(2)` on Linux, so the pages go file → socket without a user-space copy. This is why
  `Server` moved from `Socket` streams to `ServerSocketChannel`/`SocketChannel` (request reads
  still go through `Channels.newInputStream`). Measured on 26 Dec over loopback (128 MB, 3 runs):
  2,511 MB/s transferTo vs 1,256 MB/s heap copy — 2.00× (`FetchThroughputBenchmark`). The missing
  per-batch copy on the read path is the interview answer: zero-copy avoids both the kernel→user
  copy and the user→kernel copy; the bytes never enter the JVM heap.

- **Delayed fetch reuses the acks=all delayed-response mechanism** (26 Dec). When the requested
  `min_bytes` is not yet available and `max_wait_ms > 0`, `FetchHandler` returns a `DelayedResponse`
  whose condition is "any error, or total available bytes ≥ min_bytes", registered on the same
  `DelayedOperations` watch list keyed by (topic, partition). Every append re-checks it; the
  connection thread's bounded wait supplies the deadline, on which the timeout body is simply the
  current snapshot (what is there, possibly empty). No second mechanism, no purger thread.

- **Delayed responses remove themselves from the watch list when they complete** (27 Dec, review
  fix). `DelayedResponse.whenDone(Runnable)` is a `CompletableFuture.whenComplete` hook;
  `DelayedOperations.watch` registers `unwatch(key, response)` through it, so a response that
  completes (condition met OR deadline expired) drops its watcher immediately. No purge sweep and
  no leak from idle fetch polls: the watch list holds only live waits.

- **ListOffsets answers earliest/latest only** (26 Dec). `-2` → firstOffset, `-1` → nextOffset,
  response timestamp -1, leader_epoch 0 (v4+). A `timestamp >= 0` lookup returns the no-result
  shape (error 0, timestamp -1, offset -1): timestamp search is not part of this row and no
  client path in scope sends it (documented stub, not a guess). Error shape and version guards
  pinned to reference Kafka 3.9 probes on 9093.

- **Log lines serialise on a `ReentrantLock`, not `System.out`'s monitor** (26 Dec). Fifty
  virtual-thread connections logging at once contended on `PrintStream`'s `synchronized` methods
  (and, under surefire, a forwarding stream's extra lock); blocked virtual threads on monitor
  acquisition pin carrier threads, which starved the pool and hung `ConcurrencyIT` about 1 run in
  4. `ReentrantLock` parks (unmounts) the waiter, so `RequestLog` takes a static lock around each
  complete line: one writer at a time, no pinning. 20/20 repeated `ConcurrencyIT` runs green.

- **fsync per batch is the castle default** (resolved Sun 27 Dec). Every append is
  `FileChannel.force`ed before `append()` returns, so the durability claim is simple:
  acknowledged = on disk, even across an OS crash. `kill -9` alone never needed this
  (the page cache survives process death) — the policy exists for the power-cut case
  and for the interview contrast with Kafka, which defaults to no fsync at all and
  leans on replication. The interval is a constructor parameter
  (`LogSegment.FLUSH_EVERY_BATCH` = 1); measuring the throughput trade is deliberately
  left as an experiment, not a default.

- **One monitor per partition log.** `PartitionLog`'s public methods are synchronized —
  concurrent producers on virtual threads must not interleave offset assignment, batch
  write and index append (the miniature of Kafka's per-log append lock). A rolled segment
  is forced before the roll so `durableOffset` stays a partition-wide guarantee;
  `durableOffset` is volatile for the delayed-response condition read. Fetch takes the
  same monitor only to snap the header positions of a `LogRange`; the actual
  `transferTo` happens on the connection thread after the monitor is released.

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
- **26 Dec 2026 21:00 cron — Week 4 rows Fri 1 Jan (Fetch v4–11) + Sat 2 Jan (ListOffsets
  v1–5 + zero-copy fetch) built.** Reference Kafka on 9093 was started for Fetch/ListOffsets
  raw-frame probes (field values and error shapes pinned) and stopped again; castle ran on
  9092 for the console producer/consumer demo (`castle-fetch-demo`, 1,000 records + 5 late
  ones) and was stopped with SIGTERM. `data/castle-fetch-demo-0` joins
  `data/castle-produce-demo-0` as gitignored demo state. Zero-copy benchmark output: 128 MB
  loopback, transferTo 2,511 MB/s vs heap copy 1,256 MB/s (2.00×). `mvn -B clean verify`:
  129 unit + 12 IT green, BUILD SUCCESS.
- **27 Dec 2026 21:00 cron — Week 4 rows Sun 3 Jan (100k produce→consume) + Mon 4 Jan
  (docs/04-read-path + CI) built; Checkpoint 4 GREEN.** Started with the 26 Dec review
  blocker (delayed-watch leak) and its two NITs. `EndToEnd100kIT` green (1 test); CLI demo
  with castle on 9092 using a scratch log dir (topic `castle-100k-demo`, scratch props in
  the dumbledore cache — no repo `data/` written): console producer 100,000 lines in 3.0 s,
  console consumer `--partition 0 --from-beginning` 100,000 lines in 2.8 s, line N ==
  value N verified; castle stopped with SIGTERM; reference Kafka on 9093 was not needed
  and not started. Benchmark re-run 2,495 vs 1,293 MB/s (1.93×). CI files
  (`.github/workflows/ci.yml`, minimal `README.md` badge) written by Snape and verified —
  the badge turns green after Bellatrix pushes. `mvn -B clean verify`: 130 unit + 13 IT
  green, BUILD SUCCESS (15.3 s).
- **28 Dec 2026 21:00 cron — Week 5 rows Thu 7 Jan (FindCoordinator + JoinGroup) + Fri 8 Jan
  (SyncGroup) built.** GroupCoordinator state machine + three handlers (keys 10/11/14) +
  replies + Server dispatch; 25 new unit tests and ConsumerGroupIT. Reference Kafka on
  9093 was started for raw-frame probes (FindCoordinator/JoinGroup/SyncGroup response
  shapes and errors pinned) and stopped again; castle ran on 9092 with a scratch log dir
  (topic `castle-group-demo`, 2 partitions, 10 records) for the console-consumer group
  demo — request log shows FindCoordinator v2 → JoinGroup v5 (79 then join) → SyncGroup
  v3 → OffsetFetch v5 rejected (Week 6); castle stopped with SIGTERM. Digest section
  appended to `docs/daily/2026-12-28.md` by Snape and verified. `mvn -B clean verify`:
  155 unit + 14 IT green, BUILD SUCCESS (15.4 s).
- **29 Dec 2026 21:00 cron — Week 5 rows Sat 9 Jan (Heartbeat v0–3, LeaveGroup, session
  expiry, DescribeGroups; `kafka-consumer-groups.sh --describe`) + Sun 10 Jan (two
  consumers, four partitions, kill one) built; Checkpoint 5 GREEN.** Reference Kafka on
  9093 was started for raw-frame probes (Heartbeat per-state answers and errors
  22/24/25/82, LeaveGroup v0–2 flattening vs v3 member errors, static removal/fencing,
  DescribeGroups v0–4 Stable/CompletingRebalance/PreparingRebalance/Empty/Dead shapes,
  authorized ops INT32_MIN vs 328) and stopped again. `TwoConsumerKillIT` (2 tests) and
  `ConsumerHeartbeatIT` (1 test) added; `harness/KillableConsumer` is the child-JVM
  SIGKILL victim. CLI demo: castle on 9092 with a scratch log dir (no repo `data/`
  written, topic `castle-hb-demo` 4 partitions), console consumer group
  `castle-checkpoint5-group` ran 70 s with session.timeout 6000 / heartbeat 1000 — a
  Heartbeat v3 every ~1 s (respBytes 6, error 0) and no rejoin; `kafka-consumer-groups.sh
  --describe --state` / `--members --verbose` populated (Stable / range / 1 member /
  4 partitions (0,1,2,3)); on exit LeaveGroup v3 → Empty; default `--describe` offset
  columns time out until Week 6 OffsetFetch. Castle and the reference broker were
  stopped afterwards (ports 9092/9093 closed). `mvn -B clean verify`: 179 unit + 17 IT
  green, BUILD SUCCESS (46.9 s).
- **30 Dec 2026 21:00 cron — Week 5 Mon 11 Jan (`docs/05-rebalance.md`) + Week 6 Thu 14
  Jan (OffsetCommit v2–7 + OffsetFetch v1–5 + resume across a broker restart) built.**
  New: `storage/OffsetsLog` (real magic-2 record-batch log at
  `<log.dirs>/__consumer_offsets-0/`, LogSegment recovery, per-batch fsync, startup
  compaction via temp file + atomic rename), `record/RecordBatchWriter` (src/main: the
  broker is the producer of its own internal topic), `broker/OffsetStore` (in-memory
  map + key/value codec), `broker/OffsetCommitHandler` (key 8), `broker/OffsetFetchHandler`
  (key 9), `GroupCoordinator.validateOffsetCommit`, `ErrorCode.OFFSET_METADATA_TOO_LARGE`
  (12), `Server` dispatch 8/9, `BrokerState` eager OffsetStore (constructor + singleBroker
  now `throws IOException`, `BrokerConfig.brokerState()` too). Tests: OffsetCommitHandlerTest
  16, OffsetFetchHandlerTest 8, OffsetsLogTest 8, RecordBatchWriterTest 5, OffsetResumeIT 1;
  existing handler test setUp signatures +`throws Exception`. Reference Kafka on 9093 was
  started for OffsetCommit/OffsetFetch raw-frame probes (and Kafka 3.9 GroupCoordinator/
  KafkaApis/GroupMetadataManager source read) and stopped again. Castle ran on 9092 with
  a scratch log dir (no repo `data/` write; topic `castle-offsets-demo`): console consumer
  group `castle-offsets-demo-group` read msg-1..5, committed (OffsetCommit v7), default
  `kafka-consumer-groups.sh --describe` showed CURRENT-OFFSET 5 / LOG-END-OFFSET 10 / LAG 5;
  SIGTERM, restart on the same dir, same group consumer printed msg-6..msg-10 (resumed,
  not replayed), describe 10/10/0; second restart compacted the offsets log 286 → 143
  bytes; `kafka-dump-log.sh --print-data-log` read `__consumer_offsets-0/…log` with
  `isvalid: true`, `magic: 2`, `count: 1`. Castle stopped with SIGTERM (ports 9092/9093
  closed). Observed: topic metadata in-memory → describe right after restart errors
  UnknownTopicOrPartition until a consumer's Metadata auto-creates the topic (recorded
  as an Open Question). `mvn -B clean verify`: 216 unit + 18 IT green, BUILD SUCCESS
  (~41 s).
- **31 Dec 2026 21:00 cron — Week 6 Fri 15 Jan (JUnit state-machine tests) + Sat 16 Jan
  (harden) built; Checkpoint 6 GREEN.** New: `GroupStateMachineTest` 7 (six group state
  transitions + session expiry; delegated to Snape and verified), the harden fixes
  (`TopicCatalog.rebuild` + wiring in `BrokerState.singleBroker` /
  `BrokerConfig.brokerState`, `OffsetsLog.rewrite` cleanup + `Rename` seam,
  `BrokerState` constructor closes `PartitionLogs` on an offsets-open failure) with
  `TopicCatalogTest` 4, `BrokerStateTest` 1, `OffsetsLogTest` +2; `TwoConsumerKillIT`
  +1 test (kill/resume from committed offsets) and the kill-to-reassignment timing
  assertion (5,880 / 6,832 ms targeted run, 6,932 / 6,787 ms in clean verify, vs the
  18,000 ms 3× session timeout budget); `KillableConsumer` now commits every non-empty
  poll. Repo-state note: an uncommitted stray `l` line in
  `src/main/java/com/castle/protocol/Header.java` (modified 18:32, would not compile)
  was removed at session start — the file is back to HEAD. CLI proof with castle on
  9092 and a scratch log dir (no repo `data/` write, topic `castle-restart-check`):
  consumer group read msg-1..5, SIGTERM, restart → `kafka-topics.sh --list` printed
  `castle-restart-check` and `kafka-get-offsets.sh` printed `castle-restart-check:0:10`
  with no metadata auto-create; `kafka-consumer-groups.sh --describe` no longer errors
  UnknownTopicOrPartition (the group describes Dead / "does not exist" until a consumer
  rejoins — membership is in-memory); a fresh consumer resumed msg-6..msg-10.
  `kafka-topics.sh --describe --topic` fails on unsupported DESCRIBE_CONFIGS (castle
  never advertised it — unchanged, not this row). Reference Kafka on 9093 was not
  started; ports 9092/9093 closed after. `mvn -B clean verify`: 230 unit + 19 IT green,
  BUILD SUCCESS (53.5 s).
- **1 Jan 2027 21:00 cron — Week 6 Sun 17 Jan (README v1) + Mon 18 Jan (docs update)
  built (docs-only).** `README.md` rewritten as the product page; new
  `docs/06-offsets.md`; `docs/00-mental-model.md` expanded folding
  `docs/01-why-log-over-queue.md` (deleted; numbering clash resolved); pointers in
  `docs/05-rebalance.md` and `docs/dev-setup.md`; context/tracker updated. No code
  or tests changed. `mvn -B clean verify`: 230 unit + 19 IT green, BUILD SUCCESS
  (51.6 s baseline, 49.8 s final). README quick start verified literally: castle on 9092 with a scratch
  `server.properties` (no repo `data/` write) — `kafka-topics.sh --create` →
  `Created topic quickstart.`, console producer 10 records, console consumer
  message-1..10 + `Processed a total of 10 messages`, group consumer 5 +
  `kafka-consumer-groups.sh --describe` 5/10/5, `kafka-dump-log.sh` count 10
  `isvalid: true` `magic: 2`, SIGTERM + restart → `kafka-topics.sh --list` →
  `quickstart`, group consumer resumed message-6..message-10. Reference Kafka on
  9093 was not started; castle stopped with SIGTERM; ports 9092/9093 closed. Docs
  edits to 00/05/dev-setup delegated to Snape and verified by diff.
- **2 Jan 2027 21:00 cron — Week 7 Thu 21 Jan (multi-broker process model + Metadata)
  + Fri 22 Jan (follower fetcher) built.** New: `cluster.properties` (3 brokers
  9092/9094/9095, `castle-repl-demo` 2 partitions [1,2] and [1,2,3]); `ClusterConfig`,
  `ClusterTopology`, `com.castle.Cluster` (one command, one JVM, per-broker state /
  port / log dir / fetcher thread), `replica/ReplicaFetcher` + `replica/FollowerConnection`
  (Fetch v11 with `replica_id` set, long-poll 500 ms), `RequestFrame.encode` +
  `Header.writeTo`; `BrokerState.topology()`, Metadata from the topology,
  NOT_LEADER_OR_FOLLOWER (6) in Produce/Fetch, `CreateTopics` rf message reworded.
  Tests: `ClusterConfigTest` 9, `ClusterTopologyTest` 3, `FollowerConnectionTest` 3,
  `ReplicaFetcherTest` 2, `ReplicationIT` 1; MetadataHandlerTest +1, FetchHandlerTest +2,
  ProduceHandlerTest +1, RequestFrameTest +1; ErrorCodeTest updated. CLI proof with the
  cluster on 9092/9094/9095 and a scratch log dir (no repo `cluster-data/` write):
  one command bound all three ports + follower banners; `kafka-topics.sh --list` from
  follower 9094 → `castle-repl-demo`; console producer bootstrapped to 9094 produced
  100 + 100 + 60 keyed records (get-offsets 0:232, 1:28); leader and follower `.log` files
  `cmp`-identical; `kafka-dump-log.sh` on follower logs `isvalid: true`; console
  consumer from 9094 printed msg-1..5 / keyed-2..4; cluster log shows
  `castle-follower-2`/`-3` Fetch v11 with data wakes (durMs ≤ 449, respBytes up to
  1617) and 500 ms empty polls. SIGTERM → ports closed. Reference Kafka 9093 was not
  started (no new probe needed). Checkpoint 7 not claimed (due Sun 3 Jan).
  `mvn -B clean verify`: 252 unit + 20 IT green, BUILD SUCCESS (43.1 s).
