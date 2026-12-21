import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from message_queue import Broker, BrokerAPI, TokenManager
from message_queue.auth import can, require
from message_queue.errors import (AuthenticationError, AuthorizationError,
                                  ValidationError)
from message_queue.reporting import health, report_markdown, report_text
from message_queue.serialization import (decode_envelope, decode_payload,
                                         encode_envelope, encode_payload)
from message_queue.scheduler import BackoffPolicy, DelayedScheduler
from message_queue.utils import human_bytes, parse_duration, percentile


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.broker = Broker()
        self.api = BrokerAPI(self.broker)

    def test_health_and_queue_lifecycle(self):
        status, body = self.api.handle("GET", "/health")
        self.assertEqual((status, body["status"]), (200, "ok"))
        status, _ = self.api.handle("POST", "/queues", {"name": "jobs"})
        self.assertEqual(status, 201)
        status, body = self.api.handle("GET", "/queues")
        self.assertEqual(body["queues"][0]["name"], "jobs")
        status, _ = self.api.handle("DELETE", "/queues/jobs")
        self.assertEqual(status, 200)

    def test_publish_consume_ack_flow(self):
        self.api.handle("POST", "/queues", {"name": "jobs"})
        status, body = self.api.handle(
            "POST", "/publish", {"queue": "jobs", "payload": {"n": 1}})
        self.assertEqual(status, 202)
        mid = body["message"]["id"]
        status, body = self.api.handle("POST", "/consume", {"queue": "jobs"})
        self.assertEqual(status, 200)
        self.assertEqual(body["delivery"]["message"]["id"], mid)
        status, _ = self.api.handle("POST", "/ack", {"message_id": mid})
        self.assertEqual(status, 200)
        status, _ = self.api.handle("POST", "/consume", {"queue": "jobs"})
        self.assertEqual(status, 204)

    def test_exchange_publish_via_api(self):
        self.api.handle("POST", "/queues", {"name": "audit"})
        self.api.handle("POST", "/exchanges", {"name": "events", "type": "topic"})
        self.api.handle("POST", "/bindings",
                        {"exchange": "events", "queue": "audit",
                         "pattern": "job.#"})
        status, body = self.api.handle(
            "POST", "/publish",
            {"exchange": "events", "routing_key": "job.created", "payload": 1})
        self.assertEqual((status, body["routed"]), (202, 1))

    def test_error_mapping(self):
        status, body = self.api.handle("GET", "/queues/missing")
        self.assertEqual(status, 404)
        self.assertEqual(body["error"], "not_found")
        status, _ = self.api.handle("POST", "/queues", {})
        self.assertEqual(status, 400)
        status, _ = self.api.handle("GET", "/no-such-route")
        self.assertEqual(status, 404)

    def test_metrics_and_report_endpoints(self):
        self.api.handle("POST", "/queues", {"name": "jobs"})
        self.api.handle("POST", "/publish", {"queue": "jobs", "payload": 1})
        status, body = self.api.handle("GET", "/metrics")
        self.assertEqual(body["counters"]["published"], 1)
        status, body = self.api.handle("GET", "/report")
        self.assertEqual(body["totals"]["depth"], 1)


class AuthTests(unittest.TestCase):
    def test_issue_verify_and_roles(self):
        tm = TokenManager("test-signing-key-123")
        token = tm.issue("alice", "producer")
        record = tm.verify(token, action="publish")
        self.assertEqual(record["subject"], "alice")
        with self.assertRaises(AuthorizationError):
            tm.verify(token, action="admin")

    def test_revoked_and_expired_tokens(self):
        tm = TokenManager("test-signing-key-123")
        token = tm.issue("bob", "consumer", ttl_seconds=10)
        with self.assertRaises(AuthenticationError):
            tm.verify(token, at=9_999_999_999)
        self.assertTrue(tm.revoke(token))
        with self.assertRaises(AuthenticationError):
            tm.verify(token)

    def test_short_signing_key_rejected(self):
        with self.assertRaises(ValidationError):
            TokenManager("short")

    def test_permission_matrix(self):
        self.assertTrue(can("admin", "admin"))
        self.assertFalse(can("readonly", "publish"))
        with self.assertRaises(AuthorizationError):
            require("consumer", "publish")

    def test_api_enforces_tokens(self):
        tm = TokenManager("test-signing-key-123")
        api = BrokerAPI(Broker(), token_manager=tm)
        status, _ = api.handle("GET", "/queues")
        self.assertEqual(status, 401)
        token = tm.issue("reader", "readonly")
        status, _ = api.handle("GET", "/queues",
                               headers={"authorization": f"Bearer {token}"})
        self.assertEqual(status, 200)
        status, _ = api.handle("POST", "/queues", {"name": "x"},
                               headers={"authorization": f"Bearer {token}"})
        self.assertEqual(status, 403)


class ReportingAndCodecTests(unittest.TestCase):
    def setUp(self):
        self.broker = Broker.demo()
        self.broker.publish("jobs", {"n": 1})

    def test_text_and_markdown_reports(self):
        text = report_text(self.broker.engine)
        self.assertIn("jobs", text)
        self.assertIn("Counters:", text)
        md = report_markdown(self.broker.engine)
        self.assertIn("| Queue |", md)

    def test_health_ok_and_degraded(self):
        self.assertEqual(health(self.broker.engine)["status"], "ok")
        self.broker.create_queue("tiny", max_length=1)
        self.broker.publish("tiny", 1)
        degraded = health(self.broker.engine)
        self.assertEqual(degraded["status"], "degraded")
        self.assertTrue(degraded["problems"])

    def test_envelope_roundtrip_and_tamper_detection(self):
        msg = self.broker.publish("jobs", {"hello": "world"})
        restored = decode_envelope(encode_envelope(msg))
        self.assertEqual(restored.id, msg.id)
        self.assertEqual(restored.payload, {"hello": "world"})
        tampered = encode_envelope(msg).replace("world", "there")
        with self.assertRaises(ValidationError):
            decode_envelope(tampered)

    def test_payload_codec(self):
        self.assertEqual(decode_payload(encode_payload([1, 2, 3])), [1, 2, 3])
        with self.assertRaises(ValidationError):
            decode_payload("!!!not-base64-json!!!")


class SchedulerAndUtilsTests(unittest.TestCase):
    def test_backoff_grows_and_caps(self):
        policy = BackoffPolicy(base=1, factor=2, cap=10)
        self.assertEqual(policy.schedule(5), [1, 2, 4, 8, 10])
        self.assertEqual(policy.total(3), 7)

    def test_delayed_scheduler(self):
        s = DelayedScheduler()
        s.schedule("a", 100)
        s.schedule("b", 50)
        s.schedule("c", 60)
        s.cancel("c")
        self.assertEqual(s.due(60), ["b"])
        self.assertEqual(s.next_due_at(), 100)
        self.assertEqual(len(s), 1)

    def test_parse_duration(self):
        self.assertEqual(parse_duration("500ms"), 0.5)
        self.assertEqual(parse_duration("5m"), 300)
        self.assertEqual(parse_duration(2), 2.0)
        with self.assertRaises(ValueError):
            parse_duration("soon")

    def test_percentile_and_human_bytes(self):
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)
        self.assertEqual(percentile([], 95), 0.0)
        self.assertEqual(human_bytes(512), "512 B")
        self.assertEqual(human_bytes(2048), "2.00 KiB")


if __name__ == "__main__":
    unittest.main()
