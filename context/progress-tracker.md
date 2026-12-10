# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- Phase 1 — Week 1, day 3 of 7 (Thu 10 Dec). Reading is done for the week; the build block is the next thing to run. No broker code yet.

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

## In Progress

- **Thu 10 Dec (build half)** — install the reference Kafka 3.9 distribution on 9093, produce and consume 100 messages, dump one segment with `kafka-dump-log.sh`; then the 4-byte length frame decoder + hexdump logger.

## Next Up

- **Fri 11 Dec** — request header v1 (correlation id, client id) + response header v0. 30 min reading on `#common-request-and-response-structure` first.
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
- Current date is Thu 10 Dec 2026, 12:51 IST. On schedule: Week 1 is Tue 8 – Mon 14 Dec.
- The two `docs/` files written so far are bullet lists. That's fine as working notes, but `PLAN.md` asks for "a paragraph plus a diagram" — expand them before they become the README's design chapter.
