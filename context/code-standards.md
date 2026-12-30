# Code Standards

## General

- Keep each package single-purpose; a class that both parses bytes and writes files is a bug.
- Fix root causes. A workaround in a request handler that compensates for a storage bug is not acceptable.
- Prefer explicit, boring code over clever abstractions. This codebase is read during interviews.
- Every non-obvious decision gets a comment explaining *why*, not *what*. The *what* should be legible from the code.
- No dependency is added to the main source set without a written reason in `progress-tracker.md`.

## Language

- Compile with `-Xlint:all -Werror`; warnings are errors.
- Use Java 21 records for all request and response value types. They are immutable and their field order documents the wire order.
- Use `ByteBuffer` in big-endian mode (the default) everywhere — Kafka's wire format is network byte order. Never flip byte order.
- Always specify charset explicitly (`StandardCharsets.UTF_8`) when converting strings and bytes.
- No `var` in method signatures or record fields; locals only where the type is obvious.
- No unchecked casts without `@SuppressWarnings` and a comment justifying it. No reflection anywhere.
- No Lombok, no codegen, no annotation processors. The point is to see the bytes.
- Close resources with try-with-resources. `FileChannel` and sockets are always explicitly managed.
- Validate all input from the network at the protocol boundary before it reaches a handler: lengths, negative counts, and bounds.

## Maven and Build

- One module. `mvn verify` runs unit tests and integration tests and is the definition of "green".
- `kafka-clients:3.9.0` is declared with `<scope>test</scope>`. Adding it to compile scope invalidates the project.
- Java release is pinned to 21 in `maven.compiler.release`. Do not raise it.
- Failsafe runs integration tests (`*IT.java`) in the `verify` phase; Surefire runs unit tests (`*Test.java`).

## Handlers

- Every handler validates its request fully before mutating state; a malformed request returns an error code, never a partial write.
- Handlers return a response object; they do not write to sockets directly.
- Long-running waits (delayed fetch, delayed produce) use timed waits with an explicit deadline — never an unbounded `wait()`.
- Every handler is exercised by at least one test that drives it through the official client, not only by a unit test.

## Data and Storage

- Record batches are stored verbatim. The broker never re-serialises a batch it received. (The broker does write the records of its own internal offsets topic as magic-2 batches — it is that topic's producer — with the same format and CRC; producer-supplied data batches are never touched.)
- The offset index is derived state: if it is deleted, the broker must be able to rebuild it by scanning the log.
- fsync is a policy, not an assumption. The configured policy is logged at startup and documented in the README.
- Anything written to disk must survive a `kill -9` at any instruction boundary, or be detectably truncated on recovery.

## File Organization

- `src/main/java/com/castle/protocol/` — primitive readers and writers, request and response records, API key and error code enums
- `src/main/java/com/castle/network/` — socket server, connection handling, framing, dispatch
- `src/main/java/com/castle/storage/` — segments, index, append, read, recovery
- `src/main/java/com/castle/broker/` — handlers, metadata, group coordinator, offset manager
- `src/main/java/com/castle/replica/` — follower fetchers, ISR, high watermark
- `src/test/java/com/castle/` — golden-byte fixtures and integration tests
- `docs/` — design documents, one per subsystem
