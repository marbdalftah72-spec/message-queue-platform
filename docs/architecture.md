# Architecture

## Subsystems

| Module | Responsibility |
|---|---|
| `queue_engine` | Owns all state: queues, exchanges, bindings, messages, dedup index. Implements publish/consume/ack/nack, overflow, TTL, visibility, dead-lettering, maintenance, snapshot state. Guarded by one re-entrant lock, so the engine is safe to share between threads. |
| `broker` | Thin facade - the API most callers use. Wires engine + clients + reporting. |
| `routing` | Pure functions: AMQP topic matching (`*`, `#`), direct and fanout routing, route explanation. |
| `scheduler` | Exponential `BackoffPolicy` (optional seeded jitter) and a `DelayedScheduler` min-heap. |
| `producer` / `consumer` | Client conveniences: batch publish with per-message error isolation, transactional outbox staging, prefetch-limited polling, handler loops, competing-consumer groups. |
| `dead_letter` | Inspect dead messages by reason/original queue, replay them (attempts reset), or discard them. |
| `metrics` / `reporting` | Thread-safe counters (global + per queue), latency percentiles, text/Markdown/JSON reports, health check. |
| `auth` | Role permissions (`admin`/`producer`/`consumer`/`readonly`) and API tokens stored only as HMAC-SHA256 digests under a caller-supplied signing key. |
| `serialization` | Canonical-JSON envelopes with SHA-256 checksums; base64 payload codec. |
| `store` | Atomic JSON snapshots (temp file, fsync, `os.replace`) and an in-memory store. |
| `config` | `BrokerConfig` from dict, JSON file, or `MQ_*` environment variables, with strict validation. |
| `api` / `server` | Transport-agnostic JSON API (`handle(method, path, body) -> (status, dict)`) plus a stdlib `ThreadingHTTPServer` shell. |
| `cli` | argparse CLI; `--db` loads/saves a snapshot around each command. |
| `validation`, `models`, `errors`, `utils` | Input rules, dataclasses, typed errors with stable codes, shared helpers. |

## Message lifecycle

```
publish ──> ready ──consume──> in_flight ──ack──> (removed)
              ^                    │
              │                    ├─ nack(requeue) ─> scheduled (back-off) ─> ready
              │                    ├─ visibility timeout ─> ready (redelivered)
              └──── replay ──── dead / DLQ <─ reject, max attempts, TTL expiry
delay > 0 ──> scheduled ──due──> ready
```

## Design decisions

- **At-least-once, not exactly-once.** Consumers must be idempotent;
  producers get idempotency help via `dedup_key`.
- **One lock, no background threads.** Time-based transitions (TTL,
  visibility, delay promotion) run in `maintenance()`, which `consume()`
  calls automatically. Tests inject `at=` timestamps, so behaviour is
  fully deterministic without sleeping.
- **Snapshot persistence, not a WAL.** Simple and atomic; suitable for
  embedding, tooling and moderate volumes. In-flight messages return to
  ready on load, mirroring a broker restart.
- **Errors carry stable codes** (`queue_full`, `not_found`, ...) that the
  API maps to HTTP statuses and the CLI prints as JSON.
