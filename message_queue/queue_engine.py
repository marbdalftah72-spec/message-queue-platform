"""The broker engine: queues, exchanges, delivery, retries, dead letters.

Semantics
---------
* Priority first (9 highest), then FIFO by global sequence number.
* A consumed message is invisible until its visibility deadline; if it is
  not acked by then it becomes ready again (at-least-once delivery).
* ``nack(requeue=True)`` schedules a retry with exponential back-off.
  After ``max_attempts`` deliveries, or on ``reject`` / TTL expiry, the
  message is dead-lettered (moved to the DLQ when one is configured).
* Publishing with a ``dedup_key`` that was already seen for that queue
  inside the dedup window returns the original message instead of
  enqueueing a copy (idempotent producers).
"""
import threading

from .config import BrokerConfig
from .errors import (ConflictError, NotFoundError, QueueFullError, RoutingError,
                     StateError)
from .metrics import Metrics
from .models import (Binding, Delivery, Exchange, Message, MessageStatus,
                     QueueConfig, validate_consumer_id)
from .routing import explain_route, route
from .store import JsonFileStore
from .utils import new_id, now_ts
from .validation import (validate_headers, validate_non_negative, validate_payload,
                         validate_priority, validate_queue_name,
                         validate_routing_key)


class QueueEngine:
    def __init__(self, config=None):
        self.config = config or BrokerConfig()
        self.queues = {}          # name -> QueueConfig
        self.exchanges = {}       # name -> Exchange
        self.bindings = []        # list[Binding]
        self.messages = {}        # queue -> list[Message]
        self._by_id = {}          # message id -> Message
        self._dedup = {}          # (queue, key) -> (message_id, seen_at)
        self._sequence = 0
        self.metrics = Metrics()
        self._lock = threading.RLock()

    # -- topology ---------------------------------------------------------
    def create_queue(self, name=None, config=None, **kwargs):
        with self._lock:
            cfg = config or QueueConfig(
                name=name,
                visibility_timeout=kwargs.pop(
                    "visibility_timeout", self.config.default_visibility_timeout),
                max_attempts=kwargs.pop("max_attempts",
                                        self.config.default_max_attempts),
                max_payload_bytes=kwargs.pop("max_payload_bytes",
                                             self.config.max_payload_bytes),
                **kwargs)
            if cfg.name in self.queues:
                raise ConflictError(f"queue {cfg.name!r} already exists")
            if cfg.dead_letter_queue and cfg.dead_letter_queue not in self.queues:
                self.create_queue(cfg.dead_letter_queue)
            self.queues[cfg.name] = cfg
            self.messages.setdefault(cfg.name, [])
            return cfg

    def ensure_queue(self, name, **kwargs):
        if name not in self.queues:
            return self.create_queue(name, **kwargs)
        return self.queues[name]

    def get_queue(self, name):
        validate_queue_name(name)
        if name not in self.queues:
            raise NotFoundError(f"queue {name!r} does not exist")
        return self.queues[name]

    def list_queues(self):
        return [self.queue_stats(name) for name in sorted(self.queues)]

    def delete_queue(self, name, *, if_empty=False):
        with self._lock:
            self.get_queue(name)
            if if_empty and self.messages.get(name):
                raise ConflictError(f"queue {name!r} is not empty")
            removed = len(self.messages.pop(name, []))
            for msg in list(self._by_id.values()):
                if msg.queue == name:
                    del self._by_id[msg.id]
            del self.queues[name]
            self.bindings = [b for b in self.bindings if b.queue != name]
            return {"queue": name, "removed_messages": removed}

    def purge_queue(self, name):
        with self._lock:
            self.get_queue(name)
            count = len(self.messages[name])
            for msg in self.messages[name]:
                self._by_id.pop(msg.id, None)
            self.messages[name] = []
            return count

    def create_exchange(self, name, type="direct", durable=True):
        with self._lock:
            if name in self.exchanges:
                raise ConflictError(f"exchange {name!r} already exists")
            ex = Exchange(name=name, type=type, durable=durable)
            self.exchanges[name] = ex
            return ex

    def get_exchange(self, name):
        if name not in self.exchanges:
            raise NotFoundError(f"exchange {name!r} does not exist")
        return self.exchanges[name]

    def bind(self, exchange, queue, pattern=""):
        with self._lock:
            self.get_exchange(exchange)
            self.get_queue(queue)
            binding = Binding(exchange=exchange, queue=queue, pattern=pattern)
            if any(b.key() == binding.key() for b in self.bindings):
                raise ConflictError("binding already exists")
            self.bindings.append(binding)
            return binding

    def unbind(self, exchange, queue, pattern=""):
        with self._lock:
            before = len(self.bindings)
            self.bindings = [b for b in self.bindings
                             if b.key() != (exchange, queue, pattern)]
            if len(self.bindings) == before:
                raise NotFoundError("binding does not exist")
            return True

    def bindings_for(self, exchange):
        self.get_exchange(exchange)
        return [b for b in self.bindings if b.exchange == exchange]

    # -- publishing -------------------------------------------------------
    def publish(self, queue, payload, *, priority=5, headers=None, delay=0.0,
                ttl=None, dedup_key=None, routing_key="", exchange=None,
                correlation_id=None, reply_to=None, max_attempts=None, at=None):
        with self._lock:
            at = at if at is not None else now_ts()
            if queue not in self.queues:
                if self.config.auto_create_queues:
                    self.create_queue(queue)
                else:
                    raise NotFoundError(f"queue {queue!r} does not exist")
            cfg = self.queues[queue]
            validate_priority(priority)
            headers = validate_headers(headers)
            validate_routing_key(routing_key)
            validate_non_negative(delay, "delay")
            size = validate_payload(payload, cfg.max_payload_bytes)

            if dedup_key:
                seen = self._dedup.get((queue, dedup_key))
                if seen and at - seen[1] <= self.config.dedup_window_seconds:
                    original = self._by_id.get(seen[0])
                    if original is not None:
                        self.metrics.inc("deduplicated", queue)
                        return original

            live = [m for m in self.messages[queue]
                    if m.status != MessageStatus.DEAD]
            if cfg.max_length is not None and len(live) >= cfg.max_length:
                if cfg.overflow == "reject":
                    self.metrics.inc("rejected", queue)
                    raise QueueFullError(
                        f"queue {queue!r} is at max_length {cfg.max_length}")
                if cfg.overflow == "drop_newest":
                    self.metrics.inc("dropped", queue)
                    return None
                # drop_oldest: evict the oldest ready message
                ready = [m for m in live if m.is_ready]
                if ready:
                    victim = min(ready, key=lambda m: m.sequence)
                    self._remove(victim)
                    self.metrics.inc("dropped", queue)

            self._sequence += 1
            effective_ttl = ttl if ttl is not None else cfg.message_ttl
            msg = Message(
                queue=queue, payload=payload, headers=headers, priority=priority,
                created_at=at, available_at=at + delay,
                expires_at=(at + effective_ttl) if effective_ttl else None,
                status=MessageStatus.SCHEDULED if delay > 0 else MessageStatus.READY,
                max_attempts=max_attempts or cfg.max_attempts,
                dedup_key=dedup_key, routing_key=routing_key, exchange=exchange,
                correlation_id=correlation_id, reply_to=reply_to,
                sequence=self._sequence, size_bytes=size)
            self.messages[queue].append(msg)
            self._by_id[msg.id] = msg
            if dedup_key:
                self._dedup[(queue, dedup_key)] = (msg.id, at)
            self.metrics.inc("published", queue)
            return msg

    def publish_to_exchange(self, exchange, routing_key, payload, **kwargs):
        with self._lock:
            ex = self.get_exchange(exchange)
            validate_routing_key(routing_key)
            targets = route(ex.type, self.bindings_for(exchange), routing_key)
            if not targets:
                self.metrics.inc("unroutable")
                if kwargs.pop("mandatory", False):
                    raise RoutingError(
                        f"no queue bound to {exchange!r} matches {routing_key!r}")
                return []
            out = []
            for queue in targets:
                msg = self.publish(queue, payload, routing_key=routing_key,
                                   exchange=exchange, **kwargs)
                if msg is not None:
                    out.append(msg)
                    self.metrics.inc("routed", queue)
            return out

    def explain(self, exchange, routing_key):
        ex = self.get_exchange(exchange)
        return explain_route(ex.type, self.bindings_for(exchange), routing_key)

    # -- consumption ------------------------------------------------------
    def _ready_messages(self, queue, at):
        ready = []
        for msg in self.messages[queue]:
            if msg.status == MessageStatus.SCHEDULED and msg.available_at <= at:
                msg.status = MessageStatus.READY
            if msg.status == MessageStatus.READY and msg.available_at <= at:
                ready.append(msg)
        ready.sort(key=lambda m: (-m.priority, m.sequence))
        return ready

    def consume(self, queue, consumer_id="consumer-1", *, at=None):
        with self._lock:
            at = at if at is not None else now_ts()
            self.get_queue(queue)
            validate_consumer_id(consumer_id)
            self.maintenance(at=at)
            ready = self._ready_messages(queue, at)
            if not ready:
                return None
            msg = ready[0]
            redelivered = msg.attempts > 0
            msg.attempts += 1
            msg.status = MessageStatus.IN_FLIGHT
            msg.consumer_id = consumer_id
            msg.visible_until = at + self.queues[queue].visibility_timeout
            self.metrics.inc("delivered", queue)
            if redelivered:
                self.metrics.inc("redelivered", queue)
            self.metrics.observe_latency(max(0.0, at - msg.created_at))
            return Delivery(message=msg, delivery_tag=new_id("tag"),
                            redelivered=redelivered)

    def consume_batch(self, queue, consumer_id="consumer-1", limit=10, *, at=None):
        if limit <= 0:
            raise StateError("limit must be positive")
        out = []
        while len(out) < limit:
            delivery = self.consume(queue, consumer_id, at=at)
            if delivery is None:
                break
            out.append(delivery)
        return out

    def peek(self, queue, limit=10, *, at=None):
        with self._lock:
            at = at if at is not None else now_ts()
            self.get_queue(queue)
            return self._ready_messages(queue, at)[:limit]

    def get_message(self, message_id):
        msg = self._by_id.get(message_id)
        if msg is None:
            raise NotFoundError(f"message {message_id!r} does not exist")
        return msg

    def _remove(self, msg):
        self.messages[msg.queue] = [m for m in self.messages[msg.queue]
                                    if m.id != msg.id]
        self._by_id.pop(msg.id, None)

    def ack(self, message_id):
        with self._lock:
            msg = self.get_message(message_id)
            if msg.status != MessageStatus.IN_FLIGHT:
                raise StateError(f"cannot ack a message in state {msg.status.value}")
            msg.status = MessageStatus.ACKED
            queue = msg.queue
            self._remove(msg)
            self.metrics.inc("acked", queue)
            return True

    def nack(self, message_id, *, requeue=True, at=None):
        with self._lock:
            at = at if at is not None else now_ts()
            msg = self.get_message(message_id)
            if msg.status != MessageStatus.IN_FLIGHT:
                raise StateError(f"cannot nack a message in state {msg.status.value}")
            self.metrics.inc("nacked", msg.queue)
            if not requeue:
                return self._dead_letter(msg, "rejected", at)
            if msg.attempts >= msg.max_attempts:
                return self._dead_letter(msg, "max_attempts_exceeded", at)
            delay = self.config.backoff_policy().delay_for(msg.attempts)
            msg.status = MessageStatus.SCHEDULED if delay > 0 else MessageStatus.READY
            msg.available_at = at + delay
            msg.consumer_id = None
            msg.visible_until = None
            return msg

    def reject(self, message_id, *, at=None):
        return self.nack(message_id, requeue=False, at=at)

    def _dead_letter(self, msg, reason, at):
        cfg = self.queues[msg.queue]
        msg.dead_reason = reason
        self.metrics.inc("dead_lettered", msg.queue)
        if cfg.dead_letter_queue and cfg.dead_letter_queue in self.queues:
            self.messages[msg.queue] = [m for m in self.messages[msg.queue]
                                        if m.id != msg.id]
            msg.original_queue = msg.queue
            msg.queue = cfg.dead_letter_queue
            msg.status = MessageStatus.READY
            msg.consumer_id = None
            msg.visible_until = None
            msg.available_at = at
            msg.expires_at = None
            msg.headers = {**msg.headers, "x-dead-reason": reason,
                           "x-original-queue": msg.original_queue}
            self.messages[msg.queue].append(msg)
        else:
            msg.status = MessageStatus.DEAD
            msg.consumer_id = None
            msg.visible_until = None
        return msg

    # -- maintenance ------------------------------------------------------
    def maintenance(self, *, at=None):
        """Expire TTLs, revive visibility-expired deliveries, promote delays."""
        with self._lock:
            at = at if at is not None else now_ts()
            expired = revived = promoted = 0
            for queue in list(self.messages):
                for msg in list(self.messages[queue]):
                    if (msg.expires_at is not None and msg.expires_at <= at
                            and msg.status in (MessageStatus.READY,
                                               MessageStatus.SCHEDULED)):
                        self.metrics.inc("expired", queue)
                        self._dead_letter(msg, "ttl_expired", at)
                        expired += 1
                    elif (msg.status == MessageStatus.IN_FLIGHT
                          and msg.visible_until is not None
                          and msg.visible_until <= at):
                        if msg.attempts >= msg.max_attempts:
                            self._dead_letter(msg, "visibility_timeout_exhausted", at)
                        else:
                            msg.status = MessageStatus.READY
                            msg.consumer_id = None
                            msg.visible_until = None
                        revived += 1
                    elif (msg.status == MessageStatus.SCHEDULED
                          and msg.available_at <= at):
                        msg.status = MessageStatus.READY
                        promoted += 1
            return {"expired": expired, "revived": revived, "promoted": promoted}

    # -- inspection -------------------------------------------------------
    def queue_stats(self, name, *, at=None):
        with self._lock:
            at = at if at is not None else now_ts()
            cfg = self.get_queue(name)
            msgs = self.messages[name]
            by_status = {}
            for msg in msgs:
                by_status[msg.status.value] = by_status.get(msg.status.value, 0) + 1
            ready = self._ready_messages(name, at)
            return {
                "name": name, "config": cfg.to_dict(),
                "depth": len([m for m in msgs if m.status != MessageStatus.DEAD]),
                "ready": len(ready),
                "scheduled": by_status.get("scheduled", 0),
                "in_flight": by_status.get("in_flight", 0),
                "dead": by_status.get("dead", 0),
                "bytes": sum(m.size_bytes for m in msgs),
                "oldest_age_seconds": round(max((at - m.created_at for m in msgs),
                                                default=0.0), 3),
                "consumers": sorted({m.consumer_id for m in msgs if m.consumer_id}),
            }

    def stats(self, *, at=None):
        with self._lock:
            queues = [self.queue_stats(n, at=at) for n in sorted(self.queues)]
            return {
                "queues": queues,
                "exchanges": [e.to_dict() for e in self.exchanges.values()],
                "bindings": [b.to_dict() for b in self.bindings],
                "totals": {
                    "queues": len(queues),
                    "exchanges": len(self.exchanges),
                    "bindings": len(self.bindings),
                    "depth": sum(q["depth"] for q in queues),
                    "ready": sum(q["ready"] for q in queues),
                    "in_flight": sum(q["in_flight"] for q in queues),
                    "dead": sum(q["dead"] for q in queues),
                    "bytes": sum(q["bytes"] for q in queues),
                },
                "metrics": self.metrics.snapshot(),
            }

    # -- persistence ------------------------------------------------------
    def to_state(self):
        with self._lock:
            return {
                "config": self.config.to_dict(),
                "sequence": self._sequence,
                "queues": [q.to_dict() for q in self.queues.values()],
                "exchanges": [e.to_dict() for e in self.exchanges.values()],
                "bindings": [b.to_dict() for b in self.bindings],
                "messages": [m.to_dict() for msgs in self.messages.values()
                             for m in msgs],
                "dedup": [[q, k, mid, ts] for (q, k), (mid, ts)
                          in self._dedup.items()],
                "metrics": self.metrics.to_dict(),
            }

    @classmethod
    def from_state(cls, state):
        engine = cls(BrokerConfig.from_dict(state.get("config", {})))
        engine._sequence = state.get("sequence", 0)
        for q in state.get("queues", []):
            cfg = QueueConfig.from_dict(q)
            engine.queues[cfg.name] = cfg
            engine.messages[cfg.name] = []
        for e in state.get("exchanges", []):
            ex = Exchange.from_dict(e)
            engine.exchanges[ex.name] = ex
        engine.bindings = [Binding.from_dict(b) for b in state.get("bindings", [])]
        for raw in state.get("messages", []):
            msg = Message.from_dict(raw)
            if msg.status == MessageStatus.IN_FLIGHT:
                # A restart loses the consumer: make it deliverable again.
                msg.status = MessageStatus.READY
                msg.consumer_id = None
                msg.visible_until = None
            engine.messages.setdefault(msg.queue, []).append(msg)
            engine._by_id[msg.id] = msg
        engine._dedup = {(q, k): (mid, ts) for q, k, mid, ts
                         in state.get("dedup", [])}
        engine.metrics = Metrics.from_dict(state.get("metrics", {}))
        return engine

    def save(self, path):
        return JsonFileStore(path).save(self.to_state())

    @classmethod
    def load(cls, path):
        return cls.from_state(JsonFileStore(path).load())
