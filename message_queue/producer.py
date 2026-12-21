"""Producer client: single, batch and outbox (transactional) publishing."""
from .errors import ValidationError
from .utils import chunked


class Producer:
    def __init__(self, engine, *, default_queue=None):
        self.engine = engine
        self.default_queue = default_queue
        self._outbox = []
        self.published_count = 0

    def publish(self, payload, queue=None, **kwargs):
        queue = queue or self.default_queue
        if not queue:
            raise ValidationError("queue is required (no default_queue set)")
        msg = self.engine.publish(queue, payload, **kwargs)
        if msg is not None:
            self.published_count += 1
        return msg

    def publish_to_exchange(self, exchange, routing_key, payload, **kwargs):
        msgs = self.engine.publish_to_exchange(exchange, routing_key, payload,
                                               **kwargs)
        self.published_count += len(msgs)
        return msgs

    def publish_batch(self, payloads, queue=None, chunk_size=100, **kwargs):
        """Publish many payloads; returns (messages, errors) without aborting
        the whole batch on the first failure."""
        messages, errors = [], []
        for chunk in chunked(list(payloads), chunk_size):
            for payload in chunk:
                try:
                    msg = self.publish(payload, queue=queue, **kwargs)
                    if msg is not None:
                        messages.append(msg)
                except Exception as exc:  # per-message isolation is the point
                    errors.append({"payload": repr(payload)[:120],
                                   "error": getattr(exc, "code", "error"),
                                   "message": str(exc)})
        return messages, errors

    # Outbox: stage now, flush atomically-ish later (all-or-report).
    def stage(self, payload, queue=None, **kwargs):
        self._outbox.append((queue or self.default_queue, payload, kwargs))
        return len(self._outbox)

    @property
    def staged(self):
        return len(self._outbox)

    def flush(self):
        staged, self._outbox = self._outbox, []
        messages, errors = [], []
        for queue, payload, kwargs in staged:
            try:
                messages.append(self.publish(payload, queue=queue, **kwargs))
            except Exception as exc:
                errors.append({"queue": queue, "error": getattr(exc, "code", "error"),
                               "message": str(exc)})
        return {"published": [m for m in messages if m is not None],
                "errors": errors}

    def discard_staged(self):
        count = len(self._outbox)
        self._outbox = []
        return count
