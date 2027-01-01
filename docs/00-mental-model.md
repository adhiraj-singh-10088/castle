# 00 — Mental model: the broker's four jobs

A Kafka broker does four jobs. It stores messages in logs for consumers to read; it
handles client requests, taking write requests from producers and read requests from
consumers; it replicates data across brokers so a failed machine does not lose the
topic; and it balances load across the partitions of a topic.

castle currently implements the first two on a single broker: storing batches in
per-partition log segments, and answering the produce, fetch, metadata and group
requests that clients send. Replication arrives in Weeks 7-8 of `PLAN.md`. "Load
balancing" here is static partition assignment read from config, not a physical load
balancer in front of the broker.

## Why a log, not a queue

A queue deletes a message once it is consumed, so the queue owns the consumer's
progress and the message is gone. A log keeps every message until retention expires
and hands out readers by offset. Three things fall out of that:

- **Replayability.** A consumer can go back and re-read messages it has already read.
  Reprocessing after a bug, a new consumer starting from the beginning, and a second
  consumer group reading the same topic all cost nothing extra on the write side.
- **Consumer-owned position.** The consumer stores its own pointer — the offset it
  will read from next — so the broker does not track who has seen what. Two
  subscriptions to the same topic advance independently.
- **Efficiency.** Because order and position are just numbers, a log needs only one
  offset per subscription to know its state. There is no per-message bookkeeping, no
  acknowledgement ledger, and the write path appends without coordinating with any
  reader.

The broker is a dumb append-only log plus a lookup table; all the intelligence lives in the client.

## Where the rest of this is written down

- `docs/01-protocol-codec.md` — the protocol codec
- `docs/02-record-batch.md` — the record batch format
- `docs/03-write-path.md` — the write path
- `docs/04-read-path.md` — the read path
- `docs/05-rebalance.md` — the rebalance
- `docs/06-offsets.md` — committed offsets
