# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- Phase 0 — pre-build. Planning and context are complete; no broker code written yet.

## Current Goal

- Complete Week 1 (Tue 8 – Mon 14 Dec): framing, request/response headers, ApiVersions, Metadata, CreateTopics.

## Completed

- `idea.md` — project rationale, scope cuts, and the resume claim it supports.
- `PLAN.md` — 10-week day-by-day schedule, 18h/week mapped to actual availability, with checkpoints and cut order.
- `context/` — six context files (this set).
- Hermes desktop project `castle` anchored to this directory.

## In Progress

- None yet.

## Next Up

- Tue 8 Dec: read Kafka paper §2–3 and Kreps' *The Log*; start `docs/00-mental-model.md`.
- Thu 10 Dec: install the reference Kafka 3.9 distribution on port 9093 and produce/consume/dump one segment.

## Open Questions

- Partition count policy for auto-created topics — fixed at 1, or configurable via broker config? Decide before the Metadata handler lands.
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
- Current date is Fri 4 Dec 2026; the build starts Tue 8 Dec 2026.
