import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from message_queue import BrokerConfig
from message_queue.cli import main, run_demo
from message_queue.errors import ValidationError


def capture(argv):
    lines = []
    code = main(argv, out=lines.append)
    return code, "\n".join(lines)


class CliTests(unittest.TestCase):
    def test_demo_runs(self):
        lines = []
        broker = run_demo(out=lines.append)
        text = "\n".join(lines)
        self.assertIn("processed", text)
        self.assertIn("broker report", text)
        self.assertEqual(broker.metrics()["counters"]["deduplicated"], 1)

    def test_stateful_cli_flow_with_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = os.path.join(tmp, "mq.json")
            code, _ = capture(["--db", db, "create-queue", "jobs",
                               "--dead-letter-queue", "jobs.dlq"])
            self.assertEqual(code, 0)
            code, out = capture(["--db", db, "publish", "jobs",
                                 '{"task": "x"}', "--priority", "8"])
            self.assertEqual(code, 0)
            self.assertIn("message_id", out)
            code, out = capture(["--db", db, "consume", "jobs", "--ack"])
            self.assertEqual(code, 0)
            self.assertIn('"task": "x"', out)
            code, out = capture(["--db", db, "list-queues"])
            queues = json.loads(out)
            self.assertEqual({q["name"] for q in queues}, {"jobs", "jobs.dlq"})
            code, out = capture(["--db", db, "report", "--format", "markdown"])
            self.assertIn("# Broker report", out)
            code, out = capture(["--db", db, "health"])
            self.assertEqual(json.loads(out)["status"], "ok")

    def test_cli_exchange_flow(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = os.path.join(tmp, "mq.json")
            capture(["--db", db, "create-queue", "audit"])
            capture(["--db", db, "create-exchange", "events",
                     "--type", "topic"])
            capture(["--db", db, "bind", "events", "audit",
                     "--pattern", "job.#"])
            code, out = capture(["--db", db, "publish", "ignored", "1",
                                 "--exchange", "events",
                                 "--routing-key", "job.created"])
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(out)["routed"], 1)

    def test_cli_error_returns_nonzero(self):
        code, _ = capture(["publish", "missing-queue", "1"])
        self.assertEqual(code, 1)


class ConfigTests(unittest.TestCase):
    def test_from_dict_and_unknown_keys(self):
        cfg = BrokerConfig.from_dict({"default_max_attempts": 3})
        self.assertEqual(cfg.default_max_attempts, 3)
        with self.assertRaises(ValidationError):
            BrokerConfig.from_dict({"bogus": 1})

    def test_from_env(self):
        cfg = BrokerConfig.from_env(environ={
            "MQ_DEFAULT_MAX_ATTEMPTS": "7",
            "MQ_AUTO_CREATE_QUEUES": "true",
            "MQ_BACKOFF_BASE": "0.5",
        })
        self.assertEqual(cfg.default_max_attempts, 7)
        self.assertTrue(cfg.auto_create_queues)
        self.assertEqual(cfg.backoff_base, 0.5)

    def test_invalid_config_values(self):
        with self.assertRaises(ValidationError):
            BrokerConfig(default_max_attempts=0)
        with self.assertRaises(ValidationError):
            BrokerConfig(max_payload_bytes=-1)


if __name__ == "__main__":
    unittest.main()
