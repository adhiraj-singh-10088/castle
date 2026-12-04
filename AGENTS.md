> Application building context. Read these six files, in order, before implementing anything or making any architectural decision.

## Application Building Context

1. `context/project-overview.md` — product definition, goals, features, and scope
2. `context/architecture.md` — system structure, boundaries, storage model, and invariants
3. `context/ui-context.md` — N/A here: no UI, but read it for the logging/observability conventions
4. `context/code-standards.md` — implementation rules and conventions
5. `context/ai-workflow-rules.md` — development workflow, scoping rules, and delivery approach
6. `context/progress-tracker.md` — current phase, completed work, open questions, and next steps

Update `context/progress-tracker.md` after each meaningful implementation change.

If implementation changes the architecture, scope, or standards documented in the context files, update the relevant file before continuing.

## Project Entry Points

- `PLAN.md` — the 10-week day-by-day schedule. It is the scope authority: do not build ahead of the current day.
- `idea.md` — why the project exists, what was deliberately cut, and the claim it supports.
- `context/` — durable agent context (the six files above).

## Hard Rules (summarised; the context files are authoritative)

- `kafka-clients` is **test scope only**. Never in `src/main`.
- The broker never decodes individual records on the write path — header and CRC only.
- Reference Kafka runs on **9093**, castle on **9092**. Never swap them.
- `mvn verify` passing is the only definition of green.
