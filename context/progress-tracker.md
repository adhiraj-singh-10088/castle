# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- Phase 1 — Week 1, day 4 of 7 (Fri 11 Dec) was missed (bench press competition). Thursday's build block is complete and pushed. Catch-up: Sun 13 runs Fri + Sat, Mon 14 runs Sun's Metadata, Tue 15 runs CreateTopics + the checkpoint; Week 2 starts Wed 16.

## Current Goal

- Finish Week 1 (Tue 8 – Mon 14 Dec): framing, request/response headers, ApiVersions, Metadata, CreateTopics.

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

## In Progress

- Nothing in flight. Thursday's build block is closed; the day's "name every field in the first 20 bytes" check was met with the server's own log line.

## Next Up

- **Fri 11 Dec (moved to Sun 13)** — response header v0 + writing length-prefixed replies (the request header v1 half is already done).
- **Recovery targets (revised 12 Dec)** — Week 1 checkpoint Fri 18 (CreateTopics, 2h, birthday); Week 2 checkpoint Tue 22 (about 2h past Mon 21); Week 3 checkpoint Mon 28; Week 4 delivered 2–3 Jan with docs + CI on Mon 4. No slack left in the 15–28 Dec window.
- **Sun 13, 3h** — response header v0 (2h) + start ApiVersions. **Mon 14, 3h** — finish ApiVersions. **Tue 15** — two exams, no code. **Wed 16, 4h** — Metadata. **Thu 17** — exam, no code. **Fri 18, 2h** — CreateTopics + `kafka-topics.sh --list`, Week 1 checkpoint.
- **Sat 12 Dec** — ApiVersions v0–2 and the `UNSUPPORTED_VERSION` fallback dance; debug against tcpdump captured from 9093.
- **Sun 13 Dec** — Metadata v0–8: brokers, cluster id, controller, partitions, leader, ISR, auto-create.
- **Mon 14 Dec** — CreateTopics v0–4 + config parsing, then `docs/week1-review.md` and **Checkpoint 1**: `kafka-topics.sh --list` returns topics that castle created.

## Open Questions

- Partition count policy for auto-created topics — fixed at 1, or configurable via broker config? Decide before the Metadata handler lands (Sun 13 Dec).
- Whether the offsets log should be a real compacted topic or a plain append-only file with periodic rewrite. Decide before Week 6.
- Exact fsync default: per batch, per N batches, or time-based. Decide during the Week 3 storage work, then document it.

## Architecture Decisions

- **Java 21 over 17 or 25** — installed and default on this machine; virtual threads are stable since 21, which is the whole concurrency story.
- **Non-flexible protocol versions only** — avoids compact strings and tagged fields entirely; the single largest time saving in the project.
- **Static partition assignment instead of a controller** — automatic leader election is a Raft problem and a separate project; documented as a boundary in the README.
- **`kafka-clients` is test scope only** — if the broker could use Kafka's own classes, the exercise proves nothing.
- **No database** — all state is files in the log directory, rebuilt on startup.

## Session Notes

- Read `PLAN.md` before starting any work; it is the schedule and the scope authority.
- Read `idea.md` for why any given subsystem exists and which cuts were deliberate.
- Reference broker runs on 9093, castle on 9092. Never swap them — 9092 is what the official client defaults to.
- Current date is Sat 12 Dec 2026, 21:45 IST. Friday 11 Dec slipped (competition); the recovery plan above is agreed. The reference broker is stopped — restart it before Saturday's ApiVersions work, the data directory persists.
- Full free days, no college: **25–27 Dec** and **1–3 Jan**. Use them to absorb exam-period slippage inside the current week, and to read the next week's material early — not to start the next week's code before the current checkpoint is green. Exams run from Tue 15 Dec; end date still unknown.
- The two `docs/` files written so far are bullet lists. That's fine as working notes, but `PLAN.md` asks for "a paragraph plus a diagram" — expand them before they become the README's design chapter.
