# API reference

## Python API (`message_queue.Broker`)

Topology: `create_queue(name, max_length=None, visibility_timeout=30,
message_ttl=None, dead_letter_queue=None, max_attempts=5,
overflow="reject"|"drop_oldest"|"drop_newest", max_payload_bytes=...)`,
`ensure_queue`, `delete_queue(name, if_empty=False)`, `purge_queue`,
`list_queues`, `queue_stats`, `create_exchange(name, "direct"|"topic"|"fanout")`,
`bind(exchange, queue, pattern)`, `unbind`, `explain_route`.

Messaging: `publish(queue, payload, priority=5, headers=None, delay=0,
ttl=None, dedup_key=None, correlation_id=None, reply_to=None,
max_attempts=None)` returns the `Message` (the original, if deduplicated;
`None` if dropped by `drop_newest` overflow).
`publish_to_exchange(exchange, routing_key, payload, mandatory=False, ...)`
returns one message per target queue.
`consume(queue, consumer_id)` returns a `Delivery` or `None`;
`consume_batch`, `peek`, `ack(message_id)`, `nack(message_id, requeue=True)`,
`reject(message_id)`, `maintenance()`.

Clients: `producer(default_queue)`, `consumer(queue, id, prefetch)`,
`consumer_group(queue, group_id, members, prefetch)`.

Observability: `stats()`, `metrics()`, `report(fmt="text"|"markdown"|"json")`,
`health()`, `dead_letters` (`list_dead`, `summary`, `replay`, `replay_all`,
`discard`). Persistence: `save(path)`, `Broker.load(path)`.

All time-sensitive methods accept `at=<epoch seconds>` for deterministic
testing. Failures raise `MQError` subclasses with a stable `.code`.

## HTTP API

Start with `python3 -m message_queue --db mq.json serve --port 8765`.
Requests and responses are JSON. Errors look like
`{"error": "queue_full", "message": "...", "details": {}}` with statuses
400 validation, 401/403 auth, 404 not found, 409 conflict/invalid state,
413 too large, 422 unroutable, 429 queue full.

```bash
curl -X POST localhost:8765/queues -d '{"name": "jobs", "dead_letter_queue": "jobs.dlq"}'
curl -X POST localhost:8765/publish -d '{"queue": "jobs", "payload": {"n": 1}, "priority": 8}'
curl -X POST localhost:8765/consume -d '{"queue": "jobs", "consumer_id": "w1"}'
curl -X POST localhost:8765/ack -d '{"message_id": "msg_..."}'
curl localhost:8765/report
```

With a `TokenManager` configured, send `Authorization: Bearer <token>`;
read endpoints need `read`, publish needs `publish`, consume/ack/nack need
`consume`, topology and replay need `admin`.

## CLI

`python3 -m message_queue [--db PATH] <command>` - commands: `demo`, `init`,
`create-queue`, `delete-queue`, `purge`, `list-queues`, `create-exchange`,
`bind`, `publish`, `consume`, `ack`, `nack`, `peek`, `stats`, `health`,
`maintenance`, `report`, `dead-letters`, `replay`, `serve`.
Run any command with `-h` for its options.
