# 01 · Protocol codec — one field, one place

*Week 2 design doc (Tue 15 – Mon 21 Dec 2026). This is the chapter that explains why the
protocol package looks the way it does. It becomes part of the README's design section.*

---

## The problem a codec has

A Kafka request on the wire is a flat sequence of bytes with **no field tags and no
field separators**. There is no self-description anywhere in a body — no names, no types,
no markers where one field ends and the next begins. The only structure is the schema:
"Metadata v8 is an int32 array count, then for each topic a string and a bool, and so
on." That means correctness is not something the wire can prove — a body is only right
if the writer emitted every field in schema order, at schema width, guarded by the same
version rules the schema says. The wire cannot catch a missing field; the client just
reads the wrong bytes at the wrong offset and answers with garbage or a hang.

So the whole discipline reduces to one sentence: **every field is read in exactly one
place and written in exactly one place, in schema order, behind the same version guard
on both sides.** Everything below is a consequence of that sentence.

## Diagram — a request's journey through castle

```
 socket
   │  int32 length prefix          ┌─ RequestFrame.read ──►  body bytes (no interpretation)
   ▼                               │
 [ 4B len ][ api_key ][ api_ver ][ corr ][ client_id ][ ...body... ]
             └────────────┬────────┘     ▲
                          ▼              │ Header.parse: 4 relative reads, cursor
                    Header (record)      │ left at the body's first byte
                          │
                Server.dispatch
                  ├─ api_key unknown? ──────────► close the connection (Kafka's rule)
                  ├─ version outside window? ───► close the connection (Kafka's rule)
                  ├─ api_key 18 ─► ApiVersionsHandler (accepts ANY version — the handshake)
                  ├─ api_key 3  ─► MetadataHandler   (v0–8)
                  └─ api_key 19 ─► CreateTopicsHandler (v0–4)
                          │
                          ▼
                 ByteReader (relative reads)     ByteWriter (relative writes)
                          │                            │
                          └──── handler logic ─────────┘
                                                       │
                                     ResponseFrame.write ◄─ [ 4B len ][ corr ][ body ]
```

Two facts to take from the picture. First, the **header and body parsers are separate**:
`Header.parse` consumes exactly the four header fields and stops, so every handler starts
its `ByteBuffer` cursor at the same place regardless of client id length. Second, the
**response path is the mirror image**: response header v0 is only the correlation id echo
(because every API castle speaks is negotiated below its first flexible version, so no
tagged-field header), then the API-specific body.

## Codec discipline, in five rules

**1. Relative reads only, in schema order.** `ByteReader` reads from a `ByteBuffer`
whose position is the next unread byte; every call advances by exactly one field. No
`mark`, no `rewind`, no `skip`, no absolute indexing. If a body is fully consumed,
`remaining()` is 0 — that single assertion in a handler test catches a missing field
(reads stopped early) and an extra field (reads ran past the end) at once.

**2. Every versioned field sits behind a guard on both sides.** Read:
`if (version >= N) …`. Write: `if (version >= N) …`. The guard is not defensive
programming; it is the schema. A v3 Metadata request does not carry the two
`*_authorized_operations` bools a v8 request carries — reading them unconditionally
eats the next field's bytes. The write side has the same rule mirrored: a v3 response
must not contain a v8 field, or the client's schema-driven parse desynchronises.

**3. -1 is not 0.** Kafka encodes "absent" as -1 and "empty" as 0, and they are
different facts. A nullable string length of -1 is a `null` string; 0 is the empty
string. An int32 array count of -1 is a *null array*, which Metadata uses for "give me
all topics" — exactly what `AdminClient.listTopics()` and
`kafka-topics.sh --list` send. A count of 0 would mean "the empty set of topics": a
request for nothing. `Integer.MIN_VALUE` as an authorized-operations value means "not
requested", which castle answers for every v8 request because there are no ACLs.

**4. Version negotiation is ApiVersions' job, and it is the one API that never closes.**
Modern clients open with an ApiVersions request at their *highest* version — today that
is a flexible version whose encoding castle does not speak. The broker answers with
error 35 (`UNSUPPORTED_VERSION`) **in a v0-format body carrying the full api list**, so
the client re-reads it under v0 rules, sees `max_version=2`, and retries the handshake
at v2 on the same connection. Every other API validates its version window at dispatch
and closes the connection on a violation — the behaviour the reference broker on 9093
was probed for and confirmed (see "What real Kafka does" below).

**5. Decode nothing you will store.** The broker's job is framing, validation and
routing — never interpretation. This rule is dormant until Week 3 (the record batch
must be appended as opaque bytes, CRC-checked without decoding), but the codec package
is already shaped by it: nothing in `src/main` takes a field's semantic meaning, only
its width and position.

## What real Kafka does with a bad request (verified, not assumed)

Probed against the reference Kafka 3.9 broker on 9093 with hand-built frames, fresh
connection per case:

| Case | Real Kafka 3.9 | castle's rule |
|---|---|---|
| `api_key=999` (unknown) | `InvalidRequestException` in `RequestHeader.parse` → **connection closed, no bytes** | same: close |
| Metadata v99 (above window) | SocketServer rejects before the handler: *"api key METADATA with version 99 which is not enabled"* → **closed** | same: close |
| Produce v0 (below window) | **closed** | same: close |
| ApiVersions above castle's max (v3+) | `KafkaApis.handleApiVersionsRequest`: `hasUnsupportedRequestVersion` → **UNSUPPORTED_VERSION response** — ApiVersions is accepted "at any version so an old client can always negotiate down" | same: 35 + v0-format api list |

The plan row's Done-when ("unknown API key returns UNSUPPORTED_VERSION") turned out to
be empirically wrong for a real broker: the UNSUPPORTED_VERSION response belongs to the
*ApiVersions handshake only*. An unknown api_key closes the connection, exactly as
`docs/week1-review.md` recorded. Either way the invariant holds: a bad api_key or
version kills the **connection**, never the accept loop, never the process, never the
connection thread by surprise (the handler exits through its normal `IOException` path
and the `finally` block logs the close).

## Why it is shaped this way

The handlers are static and stateless on purpose: request in, response bytes out,
broker state as the only argument. That keeps the codec layer testable with a
`ByteBuffer` built from captured bytes — no client, no socket — and keeps the version
guards visible in one linear method instead of scattered across an object graph. The
shared helpers (`Responses.throttleTime`, `ErrorCode`) exist because the same prelude
and the same codes repeat across three response schemas, and a prelude that three
handlers hand-roll is a prelude that one handler will forget on the day a new version
is added.

*Verification for this chapter: `mvn verify` — 35 unit tests + 4 integration tests
(official `kafka-clients` 3.9 AdminClient against in-process castle; 50 pipelining
clients against it, correlation ids never crossed).*
