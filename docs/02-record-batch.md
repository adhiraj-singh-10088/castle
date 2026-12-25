# 02 — Record batch (Message Format v2)

A batch is what the broker actually stores and moves. Kafka's magic-2 format packs every
record of a partition-append into one self-describing frame: a fixed 61-byte header that
says how many records follow and how long the whole thing is, then the record bodies
behind varint lengths. The broker's contract with this format is narrow on purpose:
**validate the header and the CRC, then store the bytes verbatim.** Decoding records is
a tooling path — tests, recovery, dump — never the write path.

The tables below were checked against a real batch, field for field. The fixture
(`src/test/resources/fixtures/record-batch-v2.bin`, 128 bytes, sha256
`1e192b65e4a5ed82866f78aa652339024ff300fff7ab50c306c7de13670ba359`) is the first batch of
the reference broker's `castle-week3-0` segment — three `hello-castle-*` records produced
through `kafka-console-producer.sh` against 9093. Regenerate it with:

```bash
cd ~/tools/kafka-3.9.0
bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --create --topic castle-week3 \
  --partitions 1 --replication-factor 1
printf 'hello-castle-1\nhello-castle-2\nhello-castle-three\n' \
  | bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9093 --topic castle-week3
head -c 128 data/castle-week3-0/00000000000000000000.log \
  > src/test/resources/fixtures/record-batch-v2.bin
```

Kafka's own tool says about these bytes (full, untrimmed lines):

```
Log starting offset: 0
baseOffset: 0 lastOffset: 2 count: 3 baseSequence: 0 lastSequence: 2 producerId: 1000 producerEpoch: 0 partitionLeaderEpoch: 0 isTransactional: false isControl: false deleteHorizonMs: OptionalLong.empty position: 0 CreateTime: 1798117007382 size: 128 magic: 2 compresscodec: none crc: 4113518254 isvalid: true
| offset: 0 CreateTime: 1798117007364 keySize: -1 valueSize: 14 sequence: 0 headerKeys: [] payload: hello-castle-1
| offset: 1 CreateTime: 1798117007382 keySize: -1 valueSize: 14 sequence: 1 headerKeys: [] payload: hello-castle-2
| offset: 2 CreateTime: 1798117007382 keySize: -1 valueSize: 18 sequence: 2 headerKeys: [] payload: hello-castle-three
```

## Fixed header — 61 bytes, all big-endian

| Offset | Width | Field            | Fixture value        | Note                                                        |
|-------:|------:|------------------|----------------------|-------------------------------------------------------------|
|      0 |     8 | baseOffset       | 0                    | Rewritten by the broker on append (producer sends it as 0)  |
|      8 |     4 | batchLength      | 116                  | Everything after this field: 49 header bytes + 67 record bytes |
|     12 |     4 | partitionLeaderEpoch | 0                 | On-disk version after append; -1 pre-append                 |
|     16 |     1 | magic            | 2                    | 0x02, the only magic castle stores                          |
|     17 |     4 | crc              | 0xf52f4eae = 4113518254 | CRC-32C, scope = attributes..end (next section)           |
|     21 |     2 | attributes       | 0x0000               | bits 0–2 compression codec, 3 timestamp type, 4 transactional, 5 control, 6 delete horizon |
|     23 |     4 | lastOffsetDelta  | 2                    | Offset delta of the last record; count-1 when uncompressed  |
|     27 |     8 | baseTimestamp    | 1798117007364        | CreateTime of the first record, ms since epoch              |
|     35 |     8 | maxTimestamp     | 1798117007382        | Max record timestamp — here the last record's, +18 ms       |
|     43 |     8 | producerId       | 1000                 | Idempotent/transactional producer id; -1 = none             |
|     51 |     2 | producerEpoch    | 0                    |                                                             |
|     53 |     4 | baseSequence     | 0                    | Producer sequence of the first record                       |
|     57 |     4 | recordCount      | 3                    |                                                             |

Two checks that make the table more than a transcription: `batchLength` (116) plus its
12-byte prefix equals the batch size dump-log prints (128); and the CRC field itself
shows up in the hex at offset 17 exactly where the width column says it must.

## CRC scope

The CRC-32C covers **the attributes field through the end of the records** — bytes 21 to
128 here. baseOffset, batchLength, partitionLeaderEpoch, magic and crc are excluded. That
choice is the point of the design: the broker assigns baseOffset (and partitionLeaderEpoch)
when it appends, and rewriting those fields must not invalidate the batch the producer
signed. A flipped byte anywhere in the covered range breaks the CRC; a rewritten baseOffset
does not.

## Inner records — varint and zigzag

Each record is a varint length, then that many bytes:

| Part           | Encoding            | Record 0           | Record 1 | Record 2 |
|----------------|---------------------|--------------------|----------|----------|
| length         | varint              | 0x28 = 20          | 0x28 = 20 | 0x30 = 24 |
| attributes     | 1 byte              | 0x00               | 0x00     | 0x00     |
| timestampDelta | varlong             | 0x00 = 0           | 0x24 = 18 | 0x24 = 18 |
| offsetDelta    | varint              | 0x00 = 0           | 0x02 = 1 | 0x04 = 2 |
| keyLength      | varint, -1 = null   | 0x01 = **-1**      | 0x01 = -1 | 0x01 = -1 |
| key            | bytes               | (null)             | (null)   | (null)   |
| valueLength    | varint              | 0x1c = 14          | 0x1c = 14 | 0x24 = 18 |
| value          | bytes               | `hello-castle-1`   | `hello-castle-2` | `hello-castle-three` |
| headersCount   | varint              | 0x00 = 0           | 0x00 = 0 | 0x00 = 0 |

The varint is protobuf base-128 — 7 data bits per byte, low-order group first, high bit
set on every byte but the last — with zigzag on top so signed values fold into unsigned:
`v → (v << 1) ^ (v >> 63)` for encoding, `(u >>> 1) ^ -(u & 1)` to decode. The table's
traps, all visible in the fixture:

- **A null key is `0x01`, not a zero length.** keyLength −1 zigzags to 1; an empty key
  would be `0x00`. dump-log prints `keySize: -1` for exactly this reason.
- **Small deltas are 2× their value on the wire.** offsetDelta 1 is `0x02`, timestampDelta
  18 is `0x24` (36 unsigned). Anyone reading them as plain unsigned varints reads 1 as 0
  and 18 as 36 — the classic mis-parse.
- **Timestamps are deltas off baseTimestamp**, not absolute; offset 2's CreateTime equals
  the batch maxTimestamp because they are the same record.
- Records sit one after another with no alignment padding: record 0 spans 0x3D–0x51
  (the length varint sits at 0x3D, the body at 0x3E–0x51 — 0x50 is its last payload
  byte, 0x51 its headersCount), record 1 starts at 0x52, and the batch ends exactly
  at 128 bytes.

## Where the parser lives

`com.castle.record` in `src/main`: `VarInt` (the codec, with size helpers),
`DefaultRecord` (a decoded record — validation/tooling only), and `RecordBatch` (header
parse + validation + CRC; `records()` is the decode path the write path must not call).
`parse` validates before returning: truncation, a `batchLength` that lies about the body
size, a magic that is not 2, or a record that claims a delta out of sequence all fail
with `IOException` and a reason — the boundary rule from the protocol package, applied to
the record format.
