# castle

## Overview

castle is a Kafka-compatible message broker written from the wire protocol up in Java 21. It is a learning-and-portfolio project for a second-year CS student targeting backend and infrastructure internships: the goal is to build something whose correctness an external authority can verify, rather than another CRUD app. It solves a specific problem — most "build your own X" projects invent their own client and therefore never prove protocol compatibility — by making the official Apache Kafka client library the only client that exists.

## Goals

1. Speak the real Kafka wire protocol on port 9092 such that `kafka-clients` 3.9 producer, consumer, and admin APIs work unmodified, across 15 APIs (the 13 planned in PLAN's version-cap table plus LeaveGroup and DescribeGroups, both required by Week 5's rows).
2. Persist data in Kafka's own record batch v2 format, such that `kafka-dump-log.sh --print-data-log` parses castle's segment files without error.
3. Support consumer groups end to end: two official consumers sharing four partitions, surviving one being killed, resuming from committed offsets.
4. Replicate across three brokers with ISR tracking and high-watermark-driven `acks=all`, losing no acknowledged record when the leader is killed mid-load.
5. Recover from `kill -9` mid-write with no corruption and no phantom records.
6. Publish a reproducible benchmark table (msg/sec, MB/sec, p50/p99/p999) and one failure-retention curve showing p99 during a follower outage.

## Core User Flow

This is a server, so the "user" is an operator or a client application.

1. Operator starts the reference Kafka distribution on 9093 and castle on 9092.
2. Operator creates a topic with `kafka-topics.sh --create --bootstrap-server 127.0.0.1:9092`.
3. A producer application using the unmodified `kafka-clients` library connects and sends records.
4. castle validates each record batch's CRC-32C, appends it to a log segment, assigns offsets, and acknowledges per the requested `acks`.
5. A consumer application using the unmodified `kafka-clients` library joins a group, is assigned partitions, and fetches records from its committed offset.
6. The consumer commits offsets; on restart it resumes from them.
7. With three brokers configured, followers fetch from the leader, ISR and the high watermark advance, and killing the leader leaves all acknowledged records intact.

## Features

### Wire Protocol

- Length-prefixed framing with request header v1 and response header v0
- ApiVersions v0–2 including the `UNSUPPORTED_VERSION` downgrade handshake
- Metadata, CreateTopics, Produce, Fetch, ListOffsets
- FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch
- InitProducerId v0 so idempotent producers work by default

### Storage

- Append-only segmented log with base-offset assignment
- Record batch v2 parsing with CRC-32C validation
- Sparse offset index with binary-search lookup
- Configurable fsync policy and segment rolling by size
- Crash recovery that truncates a partial trailing batch
- Topic metadata rebuilt from the `<topic>-<partition>` directory names at startup (highest partition index + 1)

### Coordination

- Group membership state machine with generations
- Session expiry via heartbeat tracking
- Committed offsets persisted to a compacted offsets log

### Replication

- Three-broker process model with static partition assignment
- Follower fetchers using the Fetch API with `replica_id` set
- ISR tracking by lag, high-watermark advance, truncation on rejoin
- `min.insync.replicas` enforcement and manual failover

### Evidence

- Design documents in `docs/` (`00`–`06`) produced as each subsystem is learned, plus the README as the product page
- Benchmark tables and a failure-retention latency curve
- Docker Compose stack running three brokers

## Scope

### In Scope

- The 15 APIs advertised in ApiVersions (the 13 planned in PLAN's version-cap table plus LeaveGroup and DescribeGroups, required by Week 5), in non-flexible (fixed-width) versions only
- Single-partition-per-topic correctness first, multiple partitions later
- Manual promotion of a follower when a leader dies
- Crash recovery, retention by size, and zero-copy fetch
- Test-scope dependency on `kafka-clients:3.9.0` as the conformance oracle

### Out of Scope

- Automatic controller election and KRaft — partition assignment comes from a static config file
- Transactions and exactly-once semantics — requires producer ids, sequence numbers, and two-phase commit
- SASL, TLS, and all authentication
- Compression codecs — batches are stored and returned as opaque bytes, so they work without a codec
- Flexible-version encoding — all APIs stay below their flexible threshold
- Log compaction for user topics (the broker's internal offsets log is compacted at startup), tiered storage, fetch sessions, quotas

## Success Criteria

1. `kafka-console-producer.sh` and `kafka-console-consumer.sh` both work against castle with no castle-specific flags.
2. `kafka-dump-log.sh --print-data-log` prints records from a castle segment file with no CRC error.
3. Two official consumers split four partitions, one is killed, and no partition is ever double-assigned.
4. Killing the leader under `acks=all` load loses no acknowledged record; any unacknowledged tail loss is documented.
5. `kill -9` during an append, followed by restart, yields no corruption and no phantom records.
6. Every number in the README benchmark table reproduces from a command listed beside it.
