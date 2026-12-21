"""Consumer client: poll/process loops, prefetch and consumer groups."""
from .errors import ValidationError


class Consumer:
    def __init__(self, engine, queue, consumer_id="consumer-1", prefetch=1):
        if prefetch < 1:
            raise ValidationError("prefetch must be >= 1")
        self.engine = engine
        self.queue = queue
        self.consumer_id = consumer_id
        self.prefetch = prefetch
        self.processed = 0
        self.failed = 0
        self._in_flight = []

    def poll(self, at=None):
        if len(self._in_flight) >= self.prefetch:
            return None
        delivery = self.engine.consume(self.queue, self.consumer_id, at=at)
        if delivery is not None:
            self._in_flight.append(delivery.message.id)
        return delivery

    def ack(self, delivery):
        ok = self.engine.ack(delivery.message.id)
        self._in_flight = [i for i in self._in_flight if i != delivery.message.id]
        self.processed += 1
        return ok

    def nack(self, delivery, requeue=True, at=None):
        result = self.engine.nack(delivery.message.id, requeue=requeue, at=at)
        self._in_flight = [i for i in self._in_flight if i != delivery.message.id]
        self.failed += 1
        return result

    @property
    def in_flight(self):
        return len(self._in_flight)

    def process_available(self, handler, *, max_messages=100, at=None):
        """Drain ready messages through ``handler(payload, message)``.

        Handler success -> ack. Handler exception -> nack with requeue
        (the engine applies back-off / dead-lettering). Returns a summary.
        """
        summary = {"processed": 0, "failed": 0, "errors": []}
        for _ in range(max_messages):
            delivery = self.poll(at=at)
            if delivery is None:
                break
            try:
                handler(delivery.message.payload, delivery.message)
            except Exception as exc:
                self.nack(delivery, requeue=True, at=at)
                summary["failed"] += 1
                summary["errors"].append(
                    {"message_id": delivery.message.id, "error": str(exc)})
            else:
                self.ack(delivery)
                summary["processed"] += 1
        return summary


class ConsumerGroup:
    """A named set of consumers sharing one queue (competing consumers)."""

    def __init__(self, engine, queue, group_id, members=1, prefetch=1):
        if members < 1:
            raise ValidationError("a group needs at least one member")
        self.queue = queue
        self.group_id = group_id
        self.members = [Consumer(engine, queue, f"{group_id}-{i + 1}", prefetch)
                        for i in range(members)]
        self._cursor = 0

    def next_member(self):
        member = self.members[self._cursor % len(self.members)]
        self._cursor += 1
        return member

    def poll_round_robin(self, at=None):
        for _ in range(len(self.members)):
            delivery = self.next_member().poll(at=at)
            if delivery is not None:
                return delivery
        return None

    def stats(self):
        return {"group": self.group_id, "queue": self.queue,
                "members": [{"consumer_id": m.consumer_id,
                             "processed": m.processed, "failed": m.failed,
                             "in_flight": m.in_flight} for m in self.members]}
