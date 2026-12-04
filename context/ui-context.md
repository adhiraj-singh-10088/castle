# UI Context

**N/A — no UI.** castle is a headless TCP server. It has no browser front end, no desktop shell, and no visual surface of any kind.

The nearest equivalent of a "design system" here is the observability surface, which is deliberately plain:

## Human-Facing Output

- **Logs**: one structured line per request — api key, api version, correlation id, latency in microseconds, and outcome. Written to stdout by default.
- **Startup banner**: broker id, listen address, log directories, fsync policy, and the API version ranges being advertised. This is what an operator reads to confirm the broker is configured as intended.
- **Errors**: include the request's correlation id so a client-side failure can be matched to a broker-side log line.

## Conventions

- No colour codes in logs by default; a flag may enable them for interactive use.
- Never log a full record payload. Log offsets, sizes, and keys at most; values only when a debug flag is set.
- Metrics are exposed as a plain-text JSON dump on a debug port. No dashboard, no Prometheus format — a deliberate cut recorded in `PLAN.md`.

## Theme, Colours, Typography, Radius, Components, Icons

N/A — there is no rendered interface, so design tokens do not apply. Any future UI would introduce its own `ui-context.md` at that point.
