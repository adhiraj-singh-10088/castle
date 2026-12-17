# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- Phase 1 — **Week 1 complete (18 Dec 2026, after a 7-day gap)**: framing, request/response headers,
  ApiVersions, Metadata, CreateTopics. **Checkpoint 1 green.** Moving into Week 2 — codec discipline
  and control plane (Tue 15 – Mon 21 Dec).

## Current Goal

- Week 2: finish the codec package + control plane, land **Checkpoint 2** — `mvn verify` boots
  castle, an official client talks to it, tests pass.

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

## In Progress

- Nothing in flight.

## Next Up

- **Sat 19 Dec (4h)** — read `Errors.java` retriable flag (30m) + broker configs (30m). Build: error code enum + response helpers; config loading from `server.properties`; unknown API key returns `UNSUPPORTED_VERSION` instead of closing.
- **Sun 20 Dec (4h)** — read JEP 444 + virtual threads guide (1h). Build: per-connection ordering, graceful shutdown, structured request logging; 50 concurrent clients, correlation ids never crossed.
- **Mon 21 Dec (2h)** — integration harness (AdminClientIT already exists — extend/adopt); `docs/01-protocol-codec.md`; 25m JUnit skim first. **Checkpoint 2**: `mvn verify` green.
- **Reading backlog from the gap** — Week 2 Tue: message schema README (`validVersions`/`flexibleVersions`); Wed: `#compatibility` + the v7-only field in `ProduceRequest.json`; Thu: `ProduceRequest.json` walked version by version.

## Open Questions

- Whether the offsets log should be a real compacted topic or a plain append-only file with periodic rewrite. Decide before Week 6.
- Exact fsync default: per batch, per N batches, or time-based. Decide during the Week 3 storage work, then document it.

## Architecture Decisions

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
