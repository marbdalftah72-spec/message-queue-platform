# Message Queue Platform

A dependency-free message broker in pure Python (standard library only):
queues with priorities, topic/direct/fanout exchanges, at-least-once
delivery with visibility timeouts, exponential-backoff retries,
dead-letter queues with replay, delayed delivery, TTL expiry, idempotent
producers (dedup keys), consumer groups with prefetch, metrics and
reporting, hashed API tokens with role permissions, atomic JSON snapshot
persistence, a JSON HTTP API, and a CLI.

No third-party packages. Python 3.10+.

## Quick start

```bash
python3 -m message_queue demo
```

```python
from message_queue import Broker

broker = Broker()
broker.create_queue("jobs", dead_letter_queue="jobs.dlq", max_attempts=3)
broker.publish("jobs", {"task": "resize-image", "id": 42}, priority=8)

delivery = broker.consume("jobs", consumer_id="worker-1")
print(delivery.message.payload)
broker.ack(delivery.message.id)          # or broker.nack(...) to retry
print(broker.report())                    # text report; fmt="markdown"/"json"
broker.save("broker.json")                # atomic snapshot
broker = Broker.load("broker.json")       # in-flight messages become ready
```

## Exchanges and routing

```python
broker.create_queue("audit")
broker.create_exchange("events", "topic")     # direct | topic | fanout
broker.bind("events", "audit", "job.#")       # * = one word, # = many
broker.bind("events", "jobs", "job.created")
broker.publish_to_exchange("events", "job.created", {"id": 1})
broker.explain_route("events", "job.created") # why each binding matched
```

## Producer / consumer clients

```python
producer = broker.producer("jobs")
producer.stage({"n": 1}); producer.stage({"n": 2})
producer.flush()                              # outbox pattern
messages, errors = producer.publish_batch(range(100))

consumer = broker.consumer("jobs", "worker-1", prefetch=10)
summary = consumer.process_available(lambda payload, msg: handle(payload))
# handler success -> ack, handler exception -> nack (back-off / DLQ)

group = broker.consumer_group("jobs", "workers", members=4, prefetch=5)
```

## CLI

Stateful commands share state through a snapshot file (`--db`):

```bash
python3 -m message_queue --db mq.json create-queue jobs --dead-letter-queue jobs.dlq
python3 -m message_queue --db mq.json publish jobs '{"task": "x"}' --priority 8
python3 -m message_queue --db mq.json consume jobs --ack
python3 -m message_queue --db mq.json report --format markdown
python3 -m message_queue --db mq.json dead-letters
python3 -m message_queue --db mq.json serve --port 8765
```

## HTTP API

`serve` exposes the JSON API implemented in `message_queue/api.py`
(testable without sockets via `BrokerAPI.handle(method, path, body)`):

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | health + problems |
| GET | `/metrics`, `/report` | counters, latency, full report |
| GET/POST | `/queues` | list / create queues |
| GET/DELETE | `/queues/{name}` | stats / delete |
| POST | `/queues/{name}/purge` | drop all messages |
| POST | `/exchanges`, `/bindings` | topology |
| POST | `/publish` | to a queue, or via `exchange` + `routing_key` |
| POST | `/consume`, `/ack`, `/nack` | delivery lifecycle |
| GET | `/dead-letters` | inspect dead letters |
| POST | `/dead-letters/replay`, `/maintenance` | replay / housekeeping |

Optional auth: pass a `TokenManager` (caller-supplied signing key) to
`BrokerAPI`/`serve`; tokens carry `admin` / `producer` / `consumer` /
`readonly` roles and only their HMAC digests are stored.

## Semantics

- **Ordering:** priority (9 highest) first, then FIFO by sequence number.
- **Delivery:** at-least-once. A consumed message is invisible for the
  queue's `visibility_timeout`; unacked messages are redelivered.
- **Retries:** `nack(requeue=True)` reschedules with exponential back-off
  (`BrokerConfig.backoff_*`). After `max_attempts`, on `reject`, or on TTL
  expiry, the message is dead-lettered with `x-dead-reason` headers.
- **Idempotency:** publishing with an already-seen `dedup_key` (per queue,
  inside `dedup_window_seconds`) returns the original message.
- **Overflow:** `max_length` with `reject` / `drop_oldest` / `drop_newest`.
- **Persistence:** atomic JSON snapshots (temp file + rename + fsync).
  In-flight messages return to ready on load, as after a broker restart.

## Project layout

```
message_queue/
  broker.py        facade API        queue_engine.py  core broker logic
  models.py        domain models     routing.py       direct/topic/fanout
  validation.py    input rules       scheduler.py     delay + back-off
  producer.py      batch + outbox    consumer.py      prefetch + groups
  dead_letter.py   inspect/replay    metrics.py       counters + latency
  reporting.py     text/md/json      auth.py          hashed tokens, roles
  serialization.py envelopes         store.py         atomic snapshots
  config.py        dict/JSON/env     api.py           JSON API (no sockets)
  server.py        stdlib HTTP       cli.py           command line
  errors.py, utils.py, __init__.py, __main__.py
tests/             unittest suite (engine, routing, API, auth, CLI, config)
docs/              architecture, API reference, operations guide
examples/          runnable end-to-end example
```

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT - see [LICENSE](LICENSE).

## Author

Ammar, AI Engineer.

---

## 🖼️ Project Snapshot

![Message Queue Platform cover](https://capsule-render.vercel.app/api?type=waving&color=0:0f2027,50:203a43,100:2c5364&height=160&section=header&text=Message%20Queue&fontSize=38&fontColor=ffffff&animation=fadeIn)

![Message Queue Platform repository card](https://github-readme-stats.vercel.app/api/pin/?username=marbdalftah72-spec&repo=message-queue-platform&theme=tokyonight&hide_border=true)

[🌐 Portfolio](https://marbdalftah72-spec.github.io/portfolio/) · [💼 LinkedIn](https://www.linkedin.com/in/ammar-abdelfttah-4279b0325/) · [🐙 GitHub Profile](https://github.com/marbdalftah72-spec)
