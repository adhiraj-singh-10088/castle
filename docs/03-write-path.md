# 03 — The write path

Kafka's defining engineering decision is that the broker **never decodes a record it
stores**. Produce is the hottest path in any log system, and per-record parsing is the
one thing a log can refuse to do: the broker receives a self-validating batch (the CRC
over its own bytes), checks the header, appends the bytes verbatim, and records one
number — the base offset. Everything else, index entries and fetches included, is
derived from that rule. castle implements exactly this, and the Checkpoint-3 proof at
the end is Kafka's own dump tool reading a castle segment file.

## The path, end to end

```
 produce request (Week 4 wiring)
        │  raw batch bytes, verbatim from the request
        ▼
 ┌───────────────────────────────┐
 │ RecordBatch.parse (header)    │  validate: magic == 2, batchLength honest,
 │ 61-byte fixed header          │  recordCount ≥ 1 — never a record body
 └───────────────┬───────────────┘
                 ▼
 ┌───────────────────────────────┐
 │ CRC-32C                       │  scope: attributes..end of batch
 │  (java.util.zip.CRC32C)       │  baseOffset/batchLength/leaderEpoch/magic/crc excluded
 └───────────────┬───────────────┘        → mismatch: reject, CORRUPT_MESSAGE
                 ▼
 ┌───────────────────────────────┐
 │ base-offset assignment        │  rewrite bytes 0–7 with lastOffset + 1
 │ (LogSegment.append)           │  legal because baseOffset is outside the CRC scope
 └───────────────┬───────────────┘
                 ▼
 ┌───────────────────────────────┐   <log.dir>/<topic>-<partition>/
 │ FileChannel.write(positional) │   <baseOffset>.log  — bytes stored verbatim
 │ writePosition += batchSize    │   (only baseOffset differs from the wire bytes)
 └───────────────┬───────────────┘
                 ▼
 ┌───────────────────────────────┐   <baseOffset>.index — 8-byte entries
 │ OffsetIndex.maybeAppend       │   (relativeOffset, position), sparse:
 │  one entry per ~4 KB of log   │   first batch always, then on the ~4 KB boundary
 └───────────────┬───────────────┘
                 ▼
 ┌───────────────────────────────┐
 │ fsync policy                  │   castle default: per batch (see below)
 └───────────────┬───────────────┘
                 ▼
        active segment full?  ──yes──▶ roll: new <baseOffset>.log + .index
                 │no                          (base offset = nextOffset)
                 ▼
            acknowledge
```

## The three decisions worth defending

**Validation happens once, on the header.** `RecordBatch.parse` checks the fixed header
(truncation, an honest `batchLength`, magic 2) and `verifyCrc` checks the CRC-32C over
the attributes-field-to-end scope. A batch that fails either never touches the disk.
The produce path never calls `records()` — that method exists for tests, recovery
tooling and dumps, and the write-path code could not decode a record if it tried.

**The base offset is the only field the broker owns.** The producer signs the batch
with a CRC that deliberately excludes `baseOffset`, `batchLength`,
`partitionLeaderEpoch`, `magic` and `crc` — precisely the fields that change when the
batch moves from client to log. castle rewrites the 8 baseOffset bytes in the byte
array (Kafka does the same to its buffer) and stores everything else untouched. The
Checkpoint-3 proof below shows the same CRC surviving the rewrite: `crc: 4113518254,
isvalid: true` in all three stored batches.

**fsync is a policy, and castle's default is per batch.** Resolved here as the Open
Question it was: `LogSegment.FLUSH_EVERY_BATCH` (1) — every append is
`FileChannel.force`ed to disk before `append` returns. The reasoning: castle has no
throughput goal to protect, but it does have a durability claim to make in an
interview; a torn-write crash test can only prove "no phantom records" if the policy
is honest about what happens to not-yet-fsynced bytes on an *OS* crash (a process
kill loses nothing — the page cache survives — but a power cut does not). Kafka
itself defaults to no fsync at all and leans on replication; the interval is one
constructor parameter away in castle for the day that trade is worth measuring.

## Recovery: truncate, never acknowledge

Startup replays the segment files (`PartitionLog.open`). Segments before the last were
only ever rolled while complete, so they must replay cleanly — damage there fails the
open loudly instead of silently punching a hole in the offset space. The last segment
is walked with the same 12-byte prefix rule (`baseOffset` + `batchLength`) and stops at
the first batch that is truncated, fails to parse, **fails CRC-32C, or does not
continue the offset sequence** (its base offset must equal the previous batch's last
offset + 1) — the four shapes a kill -9 mid-write leaves: a short prefix, a header
whose body never flushed, a half-written body that still parses, and a batch from
another log lifetime. Length and parse checks alone would accept the middle two; the
CRC and continuity gates close them. The file is then truncated back to the end of the
last complete batch, so log end offset = last acknowledged batch + 1 and nothing a
producer never heard about exists on disk.

The index gets the same distrust. It is derived state, so a deleted or unloadable
index file is deleted and rebuilt by scanning the log — never a failed open. And a
*stale* entry is just as unacceptable: before the recovery walk starts, every index
entry is validated against the log (its position inside the file, the bytes there
parsing as a batch, the batch's baseOffset matching the entry, the batch passing
CRC); any mismatch discards the index and the walk starts at 0, rebuilding it. A
rebuilt index applies the same gates as the walk, so it never covers a damaged tail.
An index that lies must never rewind the log end offset or point a fetch at the
wrong bytes.

The crash test (`PartitionLogTest.kill9MidAppendRecoversWithoutPhantomRecords`) runs a
child JVM appending `crash-<n>` batches in a loop, SIGKILLs it mid-stream, reopens the
log, and asserts every offset 0..end decodes to the value written for that offset —
then appends and continues the sequence with no gap.

## Checkpoint 3 — Kafka's own tool reads castle's log

A castle segment was built by appending the fixture batch (captured from the 9093
reference broker) three times to `PartitionLog` — castle assigned base offsets 0, 3
and 6. `kafka-dump-log.sh --print-data-log` (Kafka 3.9, the oracle distribution) parses
it — exact, untrimmed output:

```
$ bin/kafka-dump-log.sh --files .../castle-checkpoint-0/00000000000000000000.log --print-data-log
Dumping .../castle-checkpoint-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 0 lastOffset: 2 count: 3 baseSequence: 0 lastSequence: 2 producerId: 1000 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1798117007382 size: 128 magic: 2 compresscodec: none crc: 4113518254 isvalid: true
| offset: 0 CreateTime: 1798117007364 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: hello-castle-1
| offset: 1 CreateTime: 1798117007382 keySize: -1 valueSize: 14 sequence: 1 headerKeys: [] payload: hello-castle-2
| offset: 2 CreateTime: 1798117007382 keySize: -1 valueSize: 18 sequence: 2 headerKeys: [] payload: hello-castle-three
baseOffset: 3 lastOffset: 5 count: 3 baseSequence: 0 lastSequence: 2 producerId: 1000 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 128 CreateTime: 1798117007382 size: 128 magic: 2 compresscodec: none crc: 4113518254 isvalid: true
| offset: 3 CreateTime: 1798117007364 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: hello-castle-1
| offset: 4 CreateTime: 1798117007382 keySize: -1 valueSize: 14 sequence: 1 headerKeys: [] payload: hello-castle-2
| offset: 5 CreateTime: 1798117007382 keySize: -1 valueSize: 18 sequence: 2 headerKeys: [] payload: hello-castle-three
baseOffset: 6 lastOffset: 8 count: 3 baseSequence: 0 lastSequence: 2 producerId: 1000 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 256 CreateTime: 1798117007382 size: 128 magic: 2 compresscodec: none crc: 4113518254 isvalid: true
| offset: 6 CreateTime: 1798117007364 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: hello-castle-1
| offset: 7 CreateTime: 1798117007382 keySize: -1 valueSize: 14 sequence: 1 headerKeys: [] payload: hello-castle-2
| offset: 8 CreateTime: 1798117007382 keySize: -1 valueSize: 18 sequence: 2 headerKeys: [] payload: hello-castle-three
```

Every batch `isvalid: true` — Kafka's tool validates the same CRC castle validated on
append, after castle rewrote baseOffset. Byte-level compatibility, proven by Kafka's
own tool.
