import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from message_queue import Broker, BrokerConfig
from message_queue.errors import (ConflictError, NotFoundError, QueueFullError,
                                  StateError, ValidationError)

T = 1_000_000.0


def broker_with_queue(**cfg):
    b = Broker()
    b.create_queue("jobs", **cfg)
    return b


class PublishConsumeTests(unittest.TestCase):
    def test_publish_consume_ack_roundtrip(self):
        b = broker_with_queue()
        msg = b.publish("jobs", {"n": 1}, at=T)
        d = b.consume("jobs", at=T)
        self.assertEqual(d.message.id, msg.id)
        self.assertEqual(d.message.payload, {"n": 1})
        self.assertFalse(d.redelivered)
        self.assertTrue(b.ack(msg.id))
        self.assertIsNone(b.consume("jobs", at=T))

    def test_consume_empty_returns_none(self):
        self.assertIsNone(broker_with_queue().consume("jobs", at=T))

    def test_priority_order_then_fifo(self):
        b = broker_with_queue()
        b.publish("jobs", "low", priority=1, at=T)
        b.publish("jobs", "high-a", priority=9, at=T)
        b.publish("jobs", "high-b", priority=9, at=T)
        b.publish("jobs", "mid", priority=5, at=T)
        got = [b.consume("jobs", at=T).message.payload for _ in range(4)]
        self.assertEqual(got, ["high-a", "high-b", "mid", "low"])

    def test_publish_unknown_queue_raises(self):
        with self.assertRaises(NotFoundError):
            Broker().publish("nope", 1)

    def test_auto_create_queues_config(self):
        b = Broker(BrokerConfig(auto_create_queues=True))
        b.publish("fresh", 1, at=T)
        self.assertEqual(b.queue_stats("fresh")["ready"], 1)

    def test_duplicate_queue_conflict(self):
        b = broker_with_queue()
        with self.assertRaises(ConflictError):
            b.create_queue("jobs")

    def test_invalid_queue_name(self):
        with self.assertRaises(ValidationError):
            Broker().create_queue("bad name!")

    def test_invalid_priority(self):
        b = broker_with_queue()
        with self.assertRaises(ValidationError):
            b.publish("jobs", 1, priority=10)

    def test_oversized_payload_rejected(self):
        b = Broker()
        b.create_queue("small", max_payload_bytes=10)
        with self.assertRaises(ValidationError):
            b.publish("small", "x" * 100)

    def test_non_serialisable_payload_rejected(self):
        b = broker_with_queue()
        with self.assertRaises(ValidationError):
            b.publish("jobs", object())

    def test_headers_validated(self):
        b = broker_with_queue()
        with self.assertRaises(ValidationError):
            b.publish("jobs", 1, headers={"x": {"nested": 1}})
        msg = b.publish("jobs", 1, headers={"trace": "abc"}, at=T)
        self.assertEqual(msg.headers["trace"], "abc")

    def test_delayed_message_not_visible_until_due(self):
        b = broker_with_queue()
        b.publish("jobs", "later", delay=60, at=T)
        self.assertIsNone(b.consume("jobs", at=T + 59))
        self.assertIsNotNone(b.consume("jobs", at=T + 60))

    def test_dedup_returns_original(self):
        b = broker_with_queue()
        first = b.publish("jobs", 1, dedup_key="k1", at=T)
        second = b.publish("jobs", 1, dedup_key="k1", at=T + 1)
        self.assertEqual(first.id, second.id)
        self.assertEqual(b.queue_stats("jobs", at=T)["depth"], 1)
        self.assertEqual(b.metrics()["counters"]["deduplicated"], 1)

    def test_consume_batch_and_peek(self):
        b = broker_with_queue()
        for i in range(5):
            b.publish("jobs", i, at=T)
        self.assertEqual([m.payload for m in b.peek("jobs", 3, at=T)], [0, 1, 2])
        batch = b.consume_batch("jobs", limit=3, at=T)
        self.assertEqual([d.message.payload for d in batch], [0, 1, 2])
        self.assertEqual(b.queue_stats("jobs", at=T)["in_flight"], 3)

    def test_ack_wrong_state_raises(self):
        b = broker_with_queue()
        msg = b.publish("jobs", 1, at=T)
        with self.assertRaises(StateError):
            b.ack(msg.id)  # never delivered

    def test_ack_unknown_message_raises(self):
        with self.assertRaises(NotFoundError):
            broker_with_queue().ack("msg_missing")


class RetryAndDeadLetterTests(unittest.TestCase):
    def test_nack_requeues_with_backoff(self):
        b = broker_with_queue()
        b.publish("jobs", "x", at=T)
        d = b.consume("jobs", at=T)
        b.nack(d.message.id, at=T)
        self.assertIsNone(b.consume("jobs", at=T))       # backing off 1s
        again = b.consume("jobs", at=T + 2)
        self.assertIsNotNone(again)
        self.assertTrue(again.redelivered)
        self.assertEqual(again.message.attempts, 2)

    def test_max_attempts_dead_letters_to_dlq(self):
        b = Broker()
        b.create_queue("jobs", dead_letter_queue="jobs.dlq", max_attempts=2)
        b.publish("jobs", "poison", at=T)
        d = b.consume("jobs", at=T)
        b.nack(d.message.id, at=T)
        d = b.consume("jobs", at=T + 10)
        dead = b.nack(d.message.id, at=T + 10)
        self.assertEqual(dead.queue, "jobs.dlq")
        self.assertEqual(dead.dead_reason, "max_attempts_exceeded")
        self.assertEqual(b.queue_stats("jobs.dlq", at=T + 10)["ready"], 1)

    def test_reject_dead_letters_immediately(self):
        b = Broker()
        b.create_queue("jobs", dead_letter_queue="jobs.dlq")
        b.publish("jobs", "bad", at=T)
        d = b.consume("jobs", at=T)
        dead = b.reject(d.message.id, at=T)
        self.assertEqual(dead.dead_reason, "rejected")
        self.assertEqual(dead.headers["x-original-queue"], "jobs")

    def test_dead_without_dlq_stays_dead(self):
        b = broker_with_queue()
        b.publish("jobs", "bad", at=T)
        d = b.consume("jobs", at=T)
        dead = b.reject(d.message.id, at=T)
        self.assertEqual(dead.status.value, "dead")
        self.assertEqual(b.queue_stats("jobs", at=T)["dead"], 1)

    def test_ttl_expiry_dead_letters(self):
        b = Broker()
        b.create_queue("jobs", dead_letter_queue="jobs.dlq", message_ttl=10)
        b.publish("jobs", "stale", at=T)
        result = b.maintenance(at=T + 11)
        self.assertEqual(result["expired"], 1)
        self.assertEqual(b.dead_letters.summary()["by_reason"], {"ttl_expired": 1})

    def test_visibility_timeout_redelivers(self):
        b = broker_with_queue(visibility_timeout=30)
        b.publish("jobs", "x", at=T)
        first = b.consume("jobs", "c1", at=T)
        self.assertIsNone(b.consume("jobs", "c2", at=T + 10))
        second = b.consume("jobs", "c2", at=T + 31)
        self.assertEqual(second.message.id, first.message.id)
        self.assertTrue(second.redelivered)

    def test_replay_dead_letter(self):
        b = Broker()
        b.create_queue("jobs", dead_letter_queue="jobs.dlq")
        b.publish("jobs", "fixme", at=T)
        d = b.consume("jobs", at=T)
        b.reject(d.message.id, at=T)
        replayed = b.dead_letters.replay(d.message.id, at=T + 5)
        self.assertEqual(replayed.queue, "jobs")
        self.assertEqual(replayed.attempts, 0)
        self.assertIsNotNone(b.consume("jobs", at=T + 5))

    def test_discard_dead_letter(self):
        b = broker_with_queue()
        b.publish("jobs", "x", at=T)
        d = b.consume("jobs", at=T)
        b.reject(d.message.id, at=T)
        self.assertTrue(b.dead_letters.discard(d.message.id))
        self.assertEqual(b.dead_letters.summary()["total"], 0)


class OverflowTests(unittest.TestCase):
    def test_reject_overflow(self):
        b = broker_with_queue(max_length=1)
        b.publish("jobs", 1, at=T)
        with self.assertRaises(QueueFullError):
            b.publish("jobs", 2, at=T)

    def test_drop_oldest_overflow(self):
        b = broker_with_queue(max_length=2, overflow="drop_oldest")
        for i in range(3):
            b.publish("jobs", i, at=T)
        self.assertEqual([m.payload for m in b.peek("jobs", at=T)], [1, 2])

    def test_drop_newest_overflow(self):
        b = broker_with_queue(max_length=1, overflow="drop_newest")
        b.publish("jobs", 1, at=T)
        self.assertIsNone(b.publish("jobs", 2, at=T))
        self.assertEqual(b.queue_stats("jobs", at=T)["depth"], 1)


class TopologyAndPersistenceTests(unittest.TestCase):
    def test_delete_and_purge(self):
        b = broker_with_queue()
        b.publish("jobs", 1, at=T)
        self.assertEqual(b.purge_queue("jobs"), 1)
        b.publish("jobs", 2, at=T)
        self.assertEqual(b.delete_queue("jobs")["removed_messages"], 1)
        with self.assertRaises(NotFoundError):
            b.queue_stats("jobs")

    def test_delete_if_empty_conflict(self):
        b = broker_with_queue()
        b.publish("jobs", 1, at=T)
        with self.assertRaises(ConflictError):
            b.delete_queue("jobs", if_empty=True)

    def test_snapshot_roundtrip(self):
        b = Broker.demo()
        b.publish("jobs", {"n": 7}, at=T)
        d = b.consume("jobs", at=T)  # in-flight at save time
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "snap.json")
            info = b.save(path)
            self.assertGreater(info["bytes"], 0)
            loaded = Broker.load(path)
        self.assertEqual(loaded.queue_stats("jobs", at=T)["depth"], 1)
        # in-flight becomes ready again after a restart
        again = loaded.consume("jobs", at=T)
        self.assertEqual(again.message.id, d.message.id)
        self.assertEqual(loaded.stats()["totals"]["exchanges"], 1)

    def test_load_missing_snapshot_raises(self):
        with self.assertRaises(Exception):
            Broker.load("/nonexistent/definitely/missing.json")

    def test_stats_totals(self):
        b = Broker.demo()
        b.publish_to_exchange("events", "job.created", {"id": 1}, at=T)
        totals = b.stats(at=T)["totals"]
        self.assertEqual(totals["queues"], 3)  # jobs, jobs.dlq, audit
        self.assertEqual(totals["depth"], 2)   # routed to jobs + audit


if __name__ == "__main__":
    unittest.main()
