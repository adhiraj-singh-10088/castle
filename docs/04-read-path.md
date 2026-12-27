# 04 — The read path

The read side is two APIs: **ListOffsets**, which answers "where does this partition
start and end?", and **Fetch**, which sends the records after a given offset. The rule
that shapes both is the write path's rule seen from the other end: the broker never
decodes a record it stores, so it never decodes one it serves either. A Fetch response
carries **whole stored batches**, located through the sparse offset index and sent as
**file slices straight to the socket** — the record bytes never enter the JVM heap.
That last sentence is the zero-copy claim, and the benchmark at the end is its proof.

## The path, end to end

```
 consumer Fetch request: fetch_offset, partition_max_bytes, max_wait_ms, min_bytes
        │  header already parsed; body positioned at replica_id
        ▼
 ┌──────────────────────────────────┐
 │ FetchHandler.parse (v4–11)       │  schema order; every field read even when ignored
 │  session_id ignored              │  (replica_id, isolation_level, forgotten topics, rack_id)
 └────────────────┬─────────────────┘
                  ▼
 ┌──────────────────────────────────┐   PartitionLog.readRange(offset, maxBytes, HW)
 │ PartitionLog (synchronized)      │   TreeMap floor → the segment holding offset
 │  LogSegment.positionOf(offset)   │   1. OffsetIndex.lookup: binary search, sparse entry
 │  RecordBatch.readSummary         │   2. walk 61-byte batch headers until lastOffset ≥ offset
 └────────────────┬─────────────────┘   (baseOffset, lastOffsetDelta, size — no record bytes)
                  ▼
        LogRange(byteCount, [Slice(channel, position, length) …])
                  │   batches walked forward while ≤ maxBytes and < HW;
                  │   adjacent batches in one segment coalesce into one slice;
                  │   the first batch is always included (progress guarantee)
                  ▼
 ┌──────────────────────────────────┐   ResponseBody = ordered parts:
 │ FetchHandler.encode              │   bytes (fixed fields) + file parts (the slices)
 └────────────────┬─────────────────┘
                  ▼
 ┌──────────────────────────────────┐   ResponseFrame: int32 length + correlation id,
 │ ResponseBody.writeTo             │   then byte parts with ByteBuffer.write and file parts
 │  FileChannel.transferTo          │   with transferTo → sendfile(2) on Linux:
 └────────────────┬─────────────────┘   file pages → socket, no heap copy
                  ▼
           SocketChannel (blocking) → consumer
```

Two facts about the diagram matter more than the boxes:

- **The partition monitor is held only for the snapshot.** `readRange` is
  `synchronized` on the partition log: it reads the index, walks the headers and fixes
  each slice's file position and length in one atomic step against appends. It returns
  a `LogRange` — positions, not bytes. The `transferTo` happens afterwards on the
  connection's own thread, outside the monitor.
- **Only a 61-byte header is read per batch on the walk.** `RecordBatch.readSummary`
  parses baseOffset, batchLength, magic, lastOffsetDelta and size; it never touches
  record bytes. `RecordBatch.records()` — the decoder — is not called anywhere on the
  network path.

## The decisions worth defending

**One batch, whole.** A `fetch_offset` can point inside a batch (the consumer commits
offsets per record, batches hold many records). castle returns the whole batch that
contains the offset and lets the consumer discard records below its position — exactly
what Kafka's fetch response does. The alternative, splitting batches per record, would
force the broker to decode records on the hot path and re-serialise them, breaking the
write path's "stored verbatim" contract. The promise is therefore: *the first batch
that contains `fetch_offset` is always returned, even if it alone exceeds
`partition_max_bytes`; further batches fill up to the cap.* Without that first-batch
rule a consumer whose batch is larger than its fetch size would never make progress.

**Zero-copy is the point of the read path.** A naive response would read the batch bytes
into a heap `byte[]`, then write them to the socket: two copies (disk page cache → heap,
heap → socket buffer) and a heap allocation the size of the response. castle instead
hands the socket the **file channel and the byte range** (`protocol.ResponseBody.FilePart`),
and `FileChannel.transferTo` asks the kernel to move pages from the page cache to the
socket. On Linux that is `sendfile(2)`. Interview answer: zero-copy avoids both the
kernel→user copy and the user→kernel copy; the payload is never in the Java heap, so
there is no GC pressure proportional to fetch size. This is also why connections are
blocking `SocketChannel`s rather than `Socket` streams: `transferTo` needs a
`WritableByteChannel` that is a real channel. A fetch crossing a rolled segment yields
one slice per segment; batches inside one segment are coalesced into a single slice, so
a 1 MB page is typically one `transferTo` call.

**The measured gain.** `FetchThroughputBenchmark` sends the same 128 MB file over
loopback three times through `transferTo` and three times through a heap copy
(`read` into a `ByteBuffer` + `write`), alternating runs. Results on this machine:

| run | transferTo (sendfile) | heap copy (read+write) | speed-up |
|---|---|---|---|
| 26 Dec 2026 | 2,511 MB/s | 1,256 MB/s | 2.00× |
| review re-run 26 Dec | 2,594 MB/s | 1,338 MB/s | 1.94× |
| 27 Dec 2026 | 2,495 MB/s | 1,293 MB/s | 1.93× |

A loopback number on a laptop is evidence for the claim, not a CI gate — the benchmark
is a `main()` class in test scope, outside surefire.

**Fetch is sessionless: `session_id` is always 0.** KIP-227 fetch sessions are an
explicit cut (`project-overview.md`). A response carrying `session_id = 0` means "no
session — send the full request next time"; the official client clears its session
state and keeps sending complete Fetch requests (proved by `ConsumerIT` and the console
consumer). Any session id a request carries is parsed and ignored: the reader is
positional, so it must consume both fields to reach the topics array. A real session
would let the client omit fields it already sent; skipping that machinery is the
biggest version-field saving in the fetch API.

**High watermark = LEO = last stable offset.** Single broker, no replicas, no
transactions: every stored batch is immediately committed and visible to both isolation
levels. `high_watermark` and `last_stable_offset` are the partition's `nextOffset()`,
`log_start_offset` is its `firstOffset()`. `readRange` is capped at the high watermark
even though today it equals the LEO — the cap is the invariant, not an accident; Week 7
replaces the value with the real high watermark and `readRange` does not change.

**A delayed fetch reuses the acks=all mechanism.** When `min_bytes` is not yet
available and `max_wait_ms > 0`, `FetchHandler` returns a `DelayedResponse` registered
on the same `DelayedOperations` watch list as Produce acks=all, keyed by
(topic, partition). The condition is "any error, or total available bytes ≥ min_bytes";
it is checked once at registration and re-checked by every append to a watched
partition. The connection thread's bounded wait is the deadline: when it arrives, the
timeout body is simply the current snapshot — possibly empty. There is no purger
thread, because each waiting connection is its own timer. The watch list holds only
live waits: a response removes itself the moment its future completes (condition met
or deadline expired) via a completion hook, so an idle polling consumer's empty polls
do not accumulate (fix from the 26 Dec review).

**ListOffsets answers earliest and latest only.** `timestamp = -2` → `firstOffset()`,
`timestamp = -1` → `nextOffset()`; the response carries timestamp -1 and leader epoch 0
(v4+). That is exactly what `seekToBeginning`, `seekToEnd`, and `auto.offset.reset`
send. A lookup for a real timestamp (`timestamp ≥ 0`) gets the documented no-result
shape (error 0, timestamp -1, offset -1) — timestamp search is not part of this row.

**Errors are pinned to the reference broker, not guessed.** Raw-frame probes against
Kafka 3.9 on 9093 fixed the shapes: unknown topic or partition → error 3
(`UNKNOWN_TOPIC_OR_PARTITION`) with HW/LSO/log-start -1 and an *empty* aborted list
(count 0); fetch offset below the log start or above the LEO → error 1
(`OFFSET_OUT_OF_RANGE`) with the same -1 fields and a *null* aborted list (count -1);
a fetch exactly at the LEO → error 0 with a zero-length records field. Every one of
those details is asserted in `FetchHandlerTest` and `ListOffsetsHandlerTest`.

## Checkpoint 4 — 100,000 records through the official producer and consumer

The row's test is `EndToEnd100kIT`: one partition, one topic, 100,000 records. The
unmodified `KafkaProducer` (idempotence on by default, so an `InitProducerId` and
Produce v8 are on the wire) sends all 100,000 with a callback per record; every
callback acknowledges and the partition's log end offset is exactly 100,000. Then the
unmodified `KafkaConsumer` uses `assign()` + `seek(0)` and polls until 100,000 records
have arrived, asserting for every position that offset, key and value are the expected
one (`offset == position`, `key-i`, `value-i`) and that no record follows the last.
Because the producer splits into many batches and the consumer pages through several
Fetch v11 responses, the test exercises the offset bookkeeping, batch boundaries and
fetch limits at scale in ~1.3 s inside `mvn verify`.

The same claim was also taken through the command-line tools against a live castle on
9092 (scratch log dir, topic `castle-100k-demo`):

```
seq 1 100000 | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic castle-100k-demo
  → exit 0 in 3.0 s; request log: 1 InitProducerId v1, 79 Produce v8 requests

kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic castle-100k-demo \
    --partition 0 --from-beginning --max-messages 100000
  → 100,000 lines in 2.8 s, `Processed a total of 100000 messages`;
    line N == value N for every line (awk check); no duplicates
  → request log: ListOffsets v5, then Fetch v11 responses of 1,048,202 and 240,612 bytes
    (a 1 MB page then the remainder), a 78-byte empty poll at LEO (durMs=506), close
```

Note for the group protocol's arrival: the console consumer uses `assign()` only when
`--partition` is given. Without it, the consumer asks the group coordinator
(`FindCoordinator v2`) — Week 5's row. castle advertises the API (all 13 planned keys
are advertised) but has no handler yet, and an advertised key with no handler closes
the connection by design, so the consumer retries until Week 5 lands. Until then the
CLI demo carries `--partition 0`.

**The checkpoint, stated:** official producer and consumer work end to end, 100k
messages, order preserved. `mvn -B clean verify` → **BUILD SUCCESS, 130 unit + 13 IT
green** (`-Xlint:all -Werror` clean); the 13 ITs are AdminClientIT 2, ProducerIT 4,
ConsumerIT 4, ConcurrencyIT 2, EndToEnd100kIT 1.
