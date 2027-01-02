# Architecture Context

## Stack

| Layer | Technology | Role |
| ------- | ------------ | ------ |
| Language | Java 21 (OpenJDK 21.0.13) | All production code; virtual threads for connection handling |
| Build | Maven 3.10.0 | Dependency management, build lifecycle (`mvn verify` is the single check) |
| Testing | JUnit 5 (junit-bom) | Unit tests and end-to-end integration tests |
| Conformance oracle | `org.apache.kafka:kafka-clients:3.9.0` | Test scope only — the official client used to prove interoperability |
| Reference implementation | Apache Kafka 3.9.0 distribution | Runs on port 9093 as oracle, byte-diff source, and CLI tooling |
| Containerisation | Docker 29.10.0 + Docker Compose | Three-broker demo stack |
| Dependencies | Java standard library only | `java.net`, `java.nio`, `java.util.zip.CRC32C`, `java.util.concurrent` |

## System Boundaries

- `src/main/java/com/castle/protocol/` — wire encoding and decoding: primitive readers and writers, request and response types, API keys, error codes, plus `ResponseBody` (a response as ordered byte and file parts). Owns the byte layout and nothing else.
- `src/main/java/com/castle/network/` — socket server, connection lifecycle, framing, per-connection request ordering, dispatch. Knows about bytes, not about topics. Connections are `SocketChannel`s so `ResponseFrame` can write file parts with `FileChannel.transferTo` (zero-copy fetch).
- `src/main/java/com/castle/storage/` — `LogSegment`, offset index, append, read, fsync, recovery. Owns the on-disk format; knows nothing about the network. `PartitionLog.readRange` returns complete batches as file slices (`LogRange`) for the fetch path.
- `src/main/java/com/castle/broker/` — request handlers, topic and partition metadata, group coordinator, offset manager. Owns policy, delegates bytes to protocol and disk to storage.
- `src/main/java/com/castle/replica/` — follower fetchers (one thread per follower broker: the Fetch API with `replica_id` set, `ReplicaFetcher` + `FollowerConnection`), ISR tracking, high watermark. Owns replication state; reads from storage and metadata.
- `src/test/java/com/castle/` — golden-byte fixtures captured from the reference broker, plus integration tests driving the official client.
- `docs/` — design chapters written as each subsystem is learned (`00`–`06`), plus `docs/dev-setup.md` and `docs/week1-review.md`; `README.md` is the product page.

## Storage Model

- **Log segments (files on disk)**: `<log.dirs>/<topic>-<partition>/<baseOffset>.log`, containing raw record batches exactly as received. One directory per partition.
- **Offset index (files on disk)**: `<baseOffset>.index`, 8-byte entries mapping offset to physical position, sparse (one entry per ~4 KB of log).
- **In-memory metadata**: topic and partition definitions — rebuilt at startup from the `<topic>-<partition>/` directory names (`TopicCatalog.rebuild`: name + highest partition index + 1, internal `__` topics excluded) — plus leader and ISR assignment (from config), log start offset and log end offset per partition.
- **Cluster topology (static)**: `cluster.properties` — brokers (`broker.<id>=host:port`), `controller`, and per-partition replica lists (`topic.<name>.partitions`, `topic.<name>.replicas.<p>=leader,replica,...`). Every broker reads the same file into a `ClusterTopology`: no controller, no metadata log. A multi-broker cluster runs from one command (`com.castle.Cluster`) and gives each broker its own log directory, `<log.dirs>/broker-<id>/`.
- **In-memory group state**: members, generation, assignment blobs, heartbeats. Durable counterpart is the offsets log.
- **Offsets log (files on disk)**: committed consumer offsets, appended as magic-2 records to a compacted `__consumer_offsets`-style log at `<log.dirs>/__consumer_offsets-0/00000000000000000000.log`; startup replays it and compacts to one record per key (temp segment + atomic rename).
- **No database.** Nothing is stored outside the broker's log directories; state is rebuilt by replaying or scanning files on startup.

## Auth and Access Model

- **No authentication.** SASL and TLS are explicitly out of scope; any client that can open a TCP connection to 9092 is trusted. This is stated in the README so it is a boundary, not an oversight.
- **No ownership or multi-tenancy.** A single broker process serves a single trust domain.
- **Access control is absent by design**, replacing what Kafka calls ACLs. The security posture is "local development and evaluation only".
- **Offsets are scoped by group id**, which is the only isolation in the system: two groups reading the same partition do not see each other's committed offsets.

## Invariants

1. The broker must never decode individual records on the write path. It validates the batch header and CRC, appends the bytes, and indexes the offset. Anything requiring record-level parsing belongs in tests, not the hot path.
2. An offset, once assigned and acknowledged, can never be reassigned or changed. Log end offset is monotonically increasing within a partition.
3. No request handler performs blocking disk I/O while holding a lock that a producer's append path needs.
4. A consumer can never read past the high watermark; the high watermark can never exceed the log end offset.
5. Every byte written to the network is produced by the protocol package — no handler constructs wire bytes inline.
6. The `kafka-clients` dependency must never appear in the main source set. Only `src/test` may reference it.
7. Fetch record bytes are file slices from the segment log, sent with `FileChannel.transferTo`; record bytes never pass through the heap on the read path, and the socket write happens outside the partition monitor.
