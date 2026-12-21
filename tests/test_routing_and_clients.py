import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from message_queue import Broker, match_topic
from message_queue.errors import ConflictError, RoutingError

T = 2_000_000.0


class TopicMatchingTests(unittest.TestCase):
    def test_exact(self):
        self.assertTrue(match_topic("job.created", "job.created"))
        self.assertFalse(match_topic("job.created", "job.deleted"))

    def test_star_matches_one_word(self):
        self.assertTrue(match_topic("job.*", "job.created"))
        self.assertFalse(match_topic("job.*", "job.a.b"))
        self.assertFalse(match_topic("job.*", "job"))

    def test_hash_matches_many_words(self):
        self.assertTrue(match_topic("job.#", "job"))
        self.assertTrue(match_topic("job.#", "job.a.b.c"))
        self.assertTrue(match_topic("#", "anything.at.all"))
        self.assertTrue(match_topic("#.created", "a.b.created"))
        self.assertFalse(match_topic("job.#.done", "job.done.x"))


class ExchangeTests(unittest.TestCase):
    def setUp(self):
        self.b = Broker()
        for q in ("a", "b", "c"):
            self.b.create_queue(q)

    def test_direct_exchange(self):
        self.b.create_exchange("ex", "direct")
        self.b.bind("ex", "a", "red")
        self.b.bind("ex", "b", "blue")
        msgs = self.b.publish_to_exchange("ex", "red", 1, at=T)
        self.assertEqual([m.queue for m in msgs], ["a"])

    def test_fanout_exchange(self):
        self.b.create_exchange("ex", "fanout")
        self.b.bind("ex", "a")
        self.b.bind("ex", "b")
        msgs = self.b.publish_to_exchange("ex", "anything", 1, at=T)
        self.assertEqual(sorted(m.queue for m in msgs), ["a", "b"])

    def test_topic_exchange_dedupes_queue(self):
        self.b.create_exchange("ex", "topic")
        self.b.bind("ex", "a", "job.#")
        self.b.bind("ex", "a", "job.created")
        msgs = self.b.publish_to_exchange("ex", "job.created", 1, at=T)
        self.assertEqual(len(msgs), 1)

    def test_unroutable_returns_empty_and_counts(self):
        self.b.create_exchange("ex", "direct")
        self.assertEqual(self.b.publish_to_exchange("ex", "x", 1, at=T), [])
        self.assertEqual(self.b.metrics()["counters"]["unroutable"], 1)

    def test_mandatory_unroutable_raises(self):
        self.b.create_exchange("ex", "direct")
        with self.assertRaises(RoutingError):
            self.b.publish_to_exchange("ex", "x", 1, mandatory=True, at=T)

    def test_duplicate_binding_conflict_and_unbind(self):
        self.b.create_exchange("ex", "direct")
        self.b.bind("ex", "a", "k")
        with self.assertRaises(ConflictError):
            self.b.bind("ex", "a", "k")
        self.assertTrue(self.b.unbind("ex", "a", "k"))

    def test_explain_route(self):
        self.b.create_exchange("ex", "topic")
        self.b.bind("ex", "a", "job.#")
        self.b.bind("ex", "b", "user.#")
        rows = self.b.explain_route("ex", "job.created")
        self.assertEqual([r["matched"] for r in rows], [True, False])


class ProducerConsumerTests(unittest.TestCase):
    def setUp(self):
        self.b = Broker()
        self.b.create_queue("jobs", dead_letter_queue="jobs.dlq", max_attempts=2)

    def test_producer_batch_isolates_errors(self):
        producer = self.b.producer("jobs")
        msgs, errors = producer.publish_batch([1, object(), 3], at=T)
        self.assertEqual(len(msgs), 2)
        self.assertEqual(len(errors), 1)

    def test_producer_outbox_flush(self):
        producer = self.b.producer("jobs")
        producer.stage({"n": 1}, at=T)
        producer.stage({"n": 2}, at=T)
        self.assertEqual(producer.staged, 2)
        result = producer.flush()
        self.assertEqual(len(result["published"]), 2)
        self.assertEqual(producer.staged, 0)

    def test_consumer_process_available(self):
        for i in range(3):
            self.b.publish("jobs", i, at=T)
        seen = []
        consumer = self.b.consumer("jobs", "w1", prefetch=5)
        summary = consumer.process_available(
            lambda payload, msg: seen.append(payload), at=T)
        self.assertEqual(summary["processed"], 3)
        self.assertEqual(seen, [0, 1, 2])
        self.assertEqual(self.b.queue_stats("jobs", at=T)["depth"], 0)

    def test_consumer_handler_failure_nacks_then_dead_letters(self):
        self.b.publish("jobs", "poison", at=T)
        consumer = self.b.consumer("jobs", "w1", prefetch=5)

        def boom(payload, msg):
            raise RuntimeError("handler failed")

        first = consumer.process_available(boom, at=T)
        self.assertEqual(first["failed"], 1)
        second = consumer.process_available(boom, at=T + 10)
        self.assertEqual(second["failed"], 1)
        self.assertEqual(self.b.dead_letters.summary()["total"], 1)

    def test_prefetch_limits_in_flight(self):
        for i in range(3):
            self.b.publish("jobs", i, at=T)
        consumer = self.b.consumer("jobs", "w1", prefetch=1)
        self.assertIsNotNone(consumer.poll(at=T))
        self.assertIsNone(consumer.poll(at=T))  # prefetch exhausted
        self.assertEqual(consumer.in_flight, 1)

    def test_consumer_group_round_robin(self):
        for i in range(4):
            self.b.publish("jobs", i, at=T)
        group = self.b.consumer_group("jobs", "workers", members=2, prefetch=5)
        deliveries = [group.poll_round_robin(at=T) for _ in range(4)]
        self.assertTrue(all(d is not None for d in deliveries))
        stats = group.stats()
        self.assertEqual(len(stats["members"]), 2)


if __name__ == "__main__":
    unittest.main()
