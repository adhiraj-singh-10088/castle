# Week 1 review — the broker answers its first requests

Status: written at the end of Week 1 (18 Dec), when the missed build days (Fri 11 – Mon 14)
were implemented. **Checkpoint 1 is green.**

## What exists now

- `protocol/ByteWriter`, `protocol/ByteReader` — the wire primitives: int8/16/32/64 (big-endian),
  bool (1 byte, 0/1), string (int16 length + UTF-8, -1 = null), array header (int32 count,
  -1 = null array). A length is always a prefix; no field tags exist below flexible versions.
- `network/ResponseFrame.write` — the response frame: int32 length, int32 correlation id
  (response header v0), body.
- `protocol/SupportedApis` + `broker/ApiVersionsHandler` — API key 18, versions 0–2, plus the
  v0-format `UNSUPPORTED_VERSION` (35) reply that carries the api key list.
- `broker/MetadataHandler` — API key 3, versions 0–8: one broker (node 1), cluster id,
  controller id, topics with partitions/leader/replicas/ISR; null topics array = all topics;
  auto-create when `allow_auto_topic_creation` is set.
- `broker/CreateTopicsHandler` — API key 19, versions 0–4: create, duplicate → 36,
  `validate_only`, replication factor must be 1 (−1 = default).
- `broker/TopicCatalog`, `broker/BrokerState` — in-memory topics (name → partition count) and
  the broker's identity (node 1, host, port, cluster id). No disk yet.
- `network/Server` — reads a frame, parses the request header, dispatches by api_key, writes a
  response frame. Unknown api_key: close the connection (same as Kafka).

## The handshake, byte for byte (captured 18 Dec against castle on 9092)

```
[conn 1] api_key=18(ApiVersions) api_version=4 correlation_id=0 client_id="adminclient-1"
[conn 1] api_key=18(ApiVersions) api_version=2 correlation_id=1 client_id="adminclient-1"
[conn 1] api_key=3(Metadata)     api_version=8 correlation_id=2 client_id="adminclient-1"
```

1. The client opens with ApiVersions **v4** — a flexible version (request header v2, tagged
   fields, compact strings). Castle does not speak it: it replies with a **v0 body**:
   `error_code=35`, then the api_keys array `[key, min, max] × 13`. No throttle field.
2. `NetworkClient.handleApiVersionsResponse` reads the max for ApiVersions (2) out of that
   list and retries **v2** on the same connection.
3. The v2 reply (`error_code=0`, api_keys, `throttle_time_ms=0`) fixes the version window for
   every other API: the client uses `min(its max, our max)` → Metadata v8, CreateTopics v4.

Then:

```
[conn 2] api_key=19(CreateTopics) api_version=4  → "Created topic castle-cli-demo."
[conn 4] api_key=3(Metadata)      api_version=8  → castle-cli-demo
```

`kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list` prints `castle-cli-demo`; creating
it again returns Kafka's own `TopicExistsException: Topic 'castle-cli-demo' already exists.`
from our error code 36 + message.

## Version-dependent shapes (the codec discipline half)

Same API, different field lists per version — the handler branches on `header.apiVersion()`:

| Field | Exists from | Consequence for v8 / v3 |
|---|---|---|
| Metadata request `allow_auto_topic_creation` | v4 | absent in a v3 request |
| Metadata request `include_{cluster,topic}_authorized_operations` | v8 | two bools read only at v8 |
| Metadata response `throttle_time_ms` | v3 | v0–v2 responses have none |
| Metadata response `rack` | v1 | v0 brokers are 3 fields |
| Metadata response `cluster_id` | v2 | v0 has none |
| Metadata response `controller_id` | v1 | v0 has none |
| Metadata response `leader_epoch` | v7 | only written at v7+ |
| Metadata response `offline_replicas` | v5 | only written at v5+ |
| Metadata response `topic_authorized_operations` | v8 | INT32_MIN = "not requested" |
| CreateTopics response `throttle_time_ms` | v2 | only written at v2+ |
| CreateTopics response `error_message` | v1 | only written at v1+ |

## Decisions made

- **Auto-create partition count: fixed at 1** (`TopicCatalog.defaultPartitions`). Single broker,
  one partition, no replica assignment to invent. Configurable later if a need shows up.
- **Authorized operations: always INT32_MIN** — "not requested / not supported"; no ACLs exist.
- **Unknown api_key → close the connection**, like Kafka's SocketServer. No error response
  exists for a request whose schema you don't know.
- **cluster id is a literal** `castle-local-0001` (we never generate one).
- **`ApiVersions` unsupported requests are answered even though the header version may be 2**
  (flexible): only the fixed four header fields are read; the rest of the body is ignored.
- **The api list advertises all 13 planned APIs with their non-flexible caps** (PLAN.md table),
  even though only 3 have handlers so far — the window is the contract.

## Verification

- `mvn verify` — 24 unit tests (ByteCodec 3, ApiVersions 3, Metadata 5, CreateTopics 4,
  RequestFrame 6, Header 3) + 2 failsafe IT (`AdminClientIT`: createTopics → listTopics, and
  describeCluster via the Metadata fallback). All green.
- `AdminClientIT` uses the unmodified `kafka-clients` 3.9 AdminClient against an in-process
  castle on an ephemeral port.
- CLI: `kafka-topics.sh --create …` / `--list` / duplicate-create error, as above.

## Open threads

- `describeTopics` (the CLI `--describe`) not exercised — AdminClient prefers
  DescribeTopicPartitions (key 75) in 3.9, which is not advertised; it falls back to Metadata.
- `is_internal` is always false; no internal topics.
- No storage: restart empties the topic catalog.
