# castle — the idea

## One sentence

A Kafka-compatible message broker, written from the wire protocol up in Java 21, that the **official** Apache Kafka client library can talk to.

## The pitch

Every "build your own X" project fails the same way: you write a server and then a client for it, and both are shaped by the same wrong assumptions. Nothing external ever validates the design. The result proves you can write code, not that you understand a protocol.

`castle` inverts that. The deliverable isn't a broker — it's **interoperability**. Real `kafka-clients` 3.9 producers, consumers, and admin tools connect to it, produce messages, join consumer groups, and replicate between three brokers. Nothing in the project's client code exists, because there is no custom client. If a byte is wrong, the official library rejects it and the demo dies.

That constraint is the whole idea.

## The insight the project is built on

> The broker is a dumb append-only log plus a lookup table. All the intelligence lives in the client.

Almost everything that looks magical about Kafka falls out of that sentence once you internalise it:

- **The broker never parses a record.** It validates a CRC over a batch, appends the bytes, and indexes the offset. The producer does batching, compression, and partitioning.
- **The broker never assigns partitions.** It runs a membership state machine, and relays an opaque assignment blob that the client-side leader computed.
- **A replica is just a consumer with a broker id.** Replication is the same `Fetch` API with `replica_id` set instead of `-1`.
- **`acks=all` is a statement about the high watermark, and the high watermark is a statement about the ISR.** Neither is about fsync.

Someone who can explain those four things has understood Kafka. Someone who has implemented them has understood distributed systems.

## Why this and not something else

The candidate projects on a resume for a backend internship are nearly all CRUD with a different noun. Todo app, weather app, URL shortener, "social network for X" — they all exercise the same four skills: routing, ORM, auth, deploy. Interviewers have read a thousand of them.

This project exercises the skills that backend teams actually interview for and nobody can fake:

| Skill | Where it shows up here |
|---|---|
| Binary protocol design | Length-prefixed framing, version negotiation, backwards compatibility |
| Storage internals | Log segments, sparse indexing, checksums, crash recovery, fsync semantics |
| Concurrency | Virtual threads per connection, per-connection ordering, fetcher threads |
| Distributed coordination | Membership, generations, ISR, high watermark, leader epoch |
| Durability reasoning | What `acks=all` promises, what it doesn't, what a crash can lose |
| Performance measurement | p50/p99/p999 under load, and a latency curve while a follower dies |

It is also *verifiable* in a way most projects aren't. "Passes `kafka-dump-log`" and "p99 recovers 8s after a follower is killed" are claims an interviewer can check, not adjectives.

## What gets built

A single Java process, `castle`, listening on 9092:

1. **Wire protocol** — 13 Kafka APIs, non-flexible versions only, negotiated down from what a modern client asks for. Produce, Fetch, ListOffsets, Metadata, CreateTopics, and the six-request consumer-group protocol.
2. **Storage** — append-only segmented log, record batch v2 parsing with CRC-32C validation, sparse offset index, configurable fsync, crash recovery that truncates a partial tail.
3. **Consumer groups** — coordinator with JoinGroup/SyncGroup/Heartbeat/LeaveGroup, session expiry, and committed offsets persisted to a compacted offsets log.
4. **Replication** — three brokers, follower fetchers, ISR tracking by lag, high-watermark advance, `min.insync.replicas`, truncation on rejoin, manual failover.

Alongside the code: six design documents in `docs/`, written as each subsystem is learned, that become the README's design chapter.

## What "done" means

The project is done when all of these are true, and not before:

- `kafka-console-producer.sh` and `kafka-console-consumer.sh` work against castle unmodified
- `kafka-dump-log.sh --print-data-log` parses castle's own segment files without complaint
- Two official consumers share four partitions, survive one being killed, and resume from committed offsets
- Killing the leader under `acks=all` load loses no acknowledged record
- `kill -9` mid-write leaves no corruption and no phantom records
- The README's benchmark table reproduces from the commands it lists

Numbers, not adjectives.

## What is deliberately not built

Stated here so it's a decision, not an omission:

- **No automatic controller election.** Partition assignment comes from a static config file. Real Kafka runs a Raft quorum for this; that's a second project.
- **No transactions, no exactly-once.** Requires producer ids, sequence numbers, markers, and a two-phase commit across the coordinator.
- **No SASL, no TLS.** Auth would add weeks and teach nothing about the systems ideas.
- **No compression codecs.** Unnecessary: the broker stores batches as opaque bytes, so gzip/snappy/lz4/zstd already work without a codec.
- **No flexible-version encoding.** Stay below every API's flexible threshold and the protocol layer stays in the simple fixed-width format. This is the single biggest time saving in the plan.
- **No log compaction, no tiered storage, no fetch sessions.**

Each of these gets one sentence in the README explaining what it would require. That paragraph is what separates "understood the system" from "followed a tutorial."

## How it's used

`PLAN.md` is the schedule: 10 weeks, 18h/week, mapped onto the actual week — reading on the two 1-hour days, building on the 4-hour days, review and buffer on Monday. This file is the *why*. That file is the *when*.

## The line it earns

> **castle — Kafka-compatible replicated broker (Java 21, ~8k LOC)** — Implemented a Kafka broker from the wire protocol up: binary request/response codec across 13 APIs, append-only segmented log with CRC-32C validation, sparse offset index, and crash recovery; consumer-group coordinator with JoinGroup/SyncGroup/Heartbeat and persisted offsets; leader–follower replication using follower fetches, ISR tracking, and high-watermark-driven `acks=all`. Verified with the official `kafka-clients` 3.9 producer, consumer and admin tools, and with `kafka-dump-log` against its own segment files. Sustains X msg/sec at p99 Y ms; p99 degrades to Z ms and recovers within W s when a follower is killed mid-stream.

## The questions it lets you answer

Why the log is the primitive instead of a queue · why pull instead of push · what the broker actually does during a rebalance · why zero-copy works and what it avoids · what `acks=all` really promises · what happens between write and fsync · why the high watermark cannot advance independently of the ISR · why ApiVersions response headers violate the protocol's own rule.

If you can answer all eight without notes, you can hold a systems interview.
