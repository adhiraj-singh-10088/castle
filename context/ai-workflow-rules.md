# AI Workflow Rules

## Approach

Build incrementally against `PLAN.md`, one subsystem at a time, in the order the protocol forces: framing, then metadata, then storage, then produce and fetch, then groups, then replication. Every step is proven by an external oracle — the official client or Kafka's own CLI tools — before the next step starts. Never implement ahead of the plan's current day; if a later subsystem seems to need earlier code, fix the earlier code rather than pulling work forward.

## Scoping Rules

- Work on one subsystem unit at a time. "Storage" is a unit; "storage plus the produce handler" is two.
- Prefer the smallest change that makes an official client succeed, then harden.
- Do not modify two packages in one step unless the change is a rename or a signature threading through them.
- Never add an API that the current day's plan does not call for, even if it is easy.

## When to Split Work

Split an implementation step if it combines:

- Wire encoding changes and storage changes
- More than one Kafka API in a single step
- A protocol change plus a behaviour change in the group coordinator
- Anything where the verification requires more than one terminal and one command

If a change cannot be verified end to end in a few minutes, the scope is too broad — split it.

## Handling Missing Requirements

- Do not invent protocol behaviour. If the spec is unclear, capture real bytes from the reference broker on 9093 and let them decide.
- If a behaviour is ambiguous, resolve it in the relevant `docs/` file before implementing, then implement to that document.
- If something is genuinely undecided, add it to `progress-tracker.md` under Open Questions and stop; do not guess and move on.
- Never disable or weaken a test to make a step pass. If the test is wrong, say so explicitly and fix the test deliberately.

## Protected Files

Do not modify unless explicitly instructed:

- `PLAN.md` — the schedule and scope decisions. Propose changes in chat instead.
- `idea.md` — the project's rationale.
- Anything under `docs/` that has been written for a completed week.
- Generated fixtures captured from the reference broker in `src/test/resources/fixtures/` — regenerate them with the documented command, never hand-edit.

## Keeping Docs in Sync

Update the relevant file whenever implementation changes:

- `docs/<subsystem>.md` — when a design decision changes or a new constraint is discovered
- `context/architecture.md` — when a package boundary, storage location, or invariant changes
- `progress-tracker.md` — after every meaningful change, always
- README — when a claim in it stops being true

## Before Moving to the Next Unit

1. The current unit works end to end against the official client or the reference CLI tool.
2. No invariant in `context/architecture.md` was violated — in particular, no record-level parsing on the write path and no `kafka-clients` in main scope.
3. `progress-tracker.md` reflects the completed work and the next unit.
4. `mvn verify` passes from a clean checkout.
5. The plan's checkpoint for that week is genuinely met, not approximated.
