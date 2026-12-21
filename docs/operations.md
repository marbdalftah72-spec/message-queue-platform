# Operations guide

## Running

- Demo: `python3 -m message_queue demo`
- API server: `python3 -m message_queue --db mq.json serve --host 127.0.0.1 --port 8765`
- One-shot CLI commands share state through the `--db` snapshot file;
  each command loads it, runs, and saves it back atomically.

## Configuration

`BrokerConfig` fields (also settable via `MQ_<FIELD>` environment
variables or a JSON file): `default_visibility_timeout`,
`default_max_attempts`, `max_payload_bytes`, `dedup_window_seconds`,
`backoff_base`, `backoff_factor`, `backoff_cap`, `auto_create_queues`,
`dead_letter_suffix`.

Tuning guidance:

- Set `visibility_timeout` above your p99 handler time, or slow handlers
  will see duplicate deliveries (safe, but wasteful).
- `max_attempts` 3-5 with back-off base 1s / factor 2 / cap 300s gives a
  poison message roughly 1+2+4+8s of retries before dead-lettering.
- Always configure a `dead_letter_queue` for production queues; a dead
  message without one is retained in place with status `dead`.
- Bound queues with `max_length` and pick an overflow policy deliberately:
  `reject` surfaces back-pressure to producers (HTTP 429),
  `drop_oldest` favours freshness, `drop_newest` favours existing work.

## Monitoring

- `GET /health` returns `ok`/`degraded` with concrete problems (full
  queues, dead messages waiting).
- `GET /metrics` exposes counters (`published`, `delivered`, `acked`,
  `nacked`, `dead_lettered`, `expired`, `deduplicated`, `unroutable`, ...)
  globally and per queue, publish rate, ack ratio, and delivery-latency
  percentiles (p50/p95/p99).
- `report --format markdown` produces a paste-ready status summary.

Alert on: growing `ready` depth with flat `acked`, any `dead_lettered`
increase, `unroutable` > 0 (binding/routing-key mismatch), and queues at
`max_length`.

## Dead-letter handling

```bash
python3 -m message_queue --db mq.json dead-letters   # inspect + reasons
python3 -m message_queue --db mq.json replay <message_id>
```

Fix the root cause first, then replay; replay resets attempts and strips
dead-letter headers. `dead_letters.replay_all()` drains a DLQ in bulk
from Python.

## Persistence and recovery

Snapshots are single JSON files written atomically (temp file + fsync +
rename), so a crash mid-save cannot corrupt the previous snapshot. On
load, in-flight messages become ready again and will be redelivered -
handlers must tolerate duplicates. Back up the snapshot file like any
other state file; there is no write-ahead log, so durability granularity
is "last completed save" (every CLI command, or whenever you call
`broker.save(path)`).

## Security notes

- No credentials are baked into the source. API tokens are issued from a
  signing key you supply to `TokenManager`; only HMAC digests are kept,
  tokens expire and can be revoked, and roles separate producers,
  consumers, readers and admins.
- Payloads are size-capped and must be JSON-serialisable; headers are
  scalar-only and count-capped. Queue/exchange/routing-key names are
  strictly validated.
- The HTTP server is plain HTTP on stdlib `http.server`: put it behind a
  TLS-terminating proxy before exposing it beyond localhost.
