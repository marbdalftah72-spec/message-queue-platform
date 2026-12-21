"""Broker facade: the API-like interface most callers should use.

    broker = Broker()
    broker.create_queue("jobs", dead_letter_queue="jobs.dlq")
    broker.publish("jobs", {"task": "resize", "id": 42})
    delivery = broker.consume("jobs")
    broker.ack(delivery.message.id)
"""
from .config import BrokerConfig
from .consumer import Consumer, ConsumerGroup
from .dead_letter import DeadLetterManager
from .producer import Producer
from .queue_engine import QueueEngine
from .reporting import build_report, health, report_markdown, report_text


class Broker:
    def __init__(self, config=None, engine=None):
        self.engine = engine or QueueEngine(config or BrokerConfig())
        self.dead_letters = DeadLetterManager(self.engine)

    # topology
    def create_queue(self, name=None, **kwargs):
        return self.engine.create_queue(name, **kwargs)

    def ensure_queue(self, name, **kwargs):
        return self.engine.ensure_queue(name, **kwargs)

    def delete_queue(self, name, **kwargs):
        return self.engine.delete_queue(name, **kwargs)

    def purge_queue(self, name):
        return self.engine.purge_queue(name)

    def list_queues(self):
        return self.engine.list_queues()

    def queue_stats(self, name, **kwargs):
        return self.engine.queue_stats(name, **kwargs)

    def create_exchange(self, name, type="direct", **kwargs):
        return self.engine.create_exchange(name, type, **kwargs)

    def bind(self, exchange, queue, pattern=""):
        return self.engine.bind(exchange, queue, pattern)

    def unbind(self, exchange, queue, pattern=""):
        return self.engine.unbind(exchange, queue, pattern)

    def explain_route(self, exchange, routing_key):
        return self.engine.explain(exchange, routing_key)

    # messaging
    def publish(self, queue, payload, **kwargs):
        return self.engine.publish(queue, payload, **kwargs)

    def publish_to_exchange(self, exchange, routing_key, payload, **kwargs):
        return self.engine.publish_to_exchange(exchange, routing_key, payload,
                                               **kwargs)

    def consume(self, queue, consumer_id="consumer-1", **kwargs):
        return self.engine.consume(queue, consumer_id, **kwargs)

    def consume_batch(self, queue, consumer_id="consumer-1", limit=10, **kwargs):
        return self.engine.consume_batch(queue, consumer_id, limit, **kwargs)

    def peek(self, queue, limit=10, **kwargs):
        return self.engine.peek(queue, limit, **kwargs)

    def ack(self, message_id):
        return self.engine.ack(message_id)

    def nack(self, message_id, **kwargs):
        return self.engine.nack(message_id, **kwargs)

    def reject(self, message_id, **kwargs):
        return self.engine.reject(message_id, **kwargs)

    def maintenance(self, **kwargs):
        return self.engine.maintenance(**kwargs)

    # clients
    def producer(self, default_queue=None):
        return Producer(self.engine, default_queue=default_queue)

    def consumer(self, queue, consumer_id="consumer-1", prefetch=1):
        return Consumer(self.engine, queue, consumer_id, prefetch)

    def consumer_group(self, queue, group_id, members=1, prefetch=1):
        return ConsumerGroup(self.engine, queue, group_id, members, prefetch)

    # observability + persistence
    def stats(self, **kwargs):
        return self.engine.stats(**kwargs)

    def metrics(self):
        return self.engine.metrics.snapshot()

    def report(self, fmt="text", **kwargs):
        if fmt == "markdown":
            return report_markdown(self.engine, **kwargs)
        if fmt == "json":
            return build_report(self.engine, **kwargs)
        return report_text(self.engine, **kwargs)

    def health(self):
        return health(self.engine)

    def save(self, path):
        return self.engine.save(path)

    @classmethod
    def load(cls, path):
        return cls(engine=QueueEngine.load(path))

    @classmethod
    def demo(cls):
        """A small pre-wired broker used by the CLI demo and the README."""
        broker = cls()
        broker.create_queue("jobs", dead_letter_queue="jobs.dlq", max_attempts=3)
        broker.create_queue("audit")
        broker.create_exchange("events", "topic")
        broker.bind("events", "audit", "job.#")
        broker.bind("events", "jobs", "job.created")
        return broker
