"""Command-line interface.

Stateful commands take ``--db PATH``: the broker snapshot is loaded if it
exists and saved back after the command, so separate invocations share
one broker. ``demo`` and ``serve`` run without a snapshot unless given.
"""
import argparse
import json
import os
import sys

from .broker import Broker
from .errors import MQError
from .reporting import report_json, report_markdown, report_text
from .utils import parse_duration


def _load(db):
    if db and os.path.exists(db):
        return Broker.load(db)
    return Broker()


def _save(broker, db):
    if db:
        broker.save(db)


def _json_arg(text):
    try:
        return json.loads(text)
    except ValueError:
        return text  # treat as a plain string payload


def build_parser():
    p = argparse.ArgumentParser(prog="mq", description="Message Queue Platform")
    p.add_argument("--db", help="snapshot file for persistent state")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="run an end-to-end in-memory demonstration")
    sub.add_parser("init", help="create an empty snapshot at --db")
    sub.add_parser("list-queues", help="list queues with depths")
    sub.add_parser("stats", help="print broker statistics as JSON")
    sub.add_parser("health", help="print broker health")
    sub.add_parser("maintenance", help="expire TTLs / revive deliveries")

    q = sub.add_parser("create-queue")
    q.add_argument("name")
    q.add_argument("--max-length", type=int)
    q.add_argument("--visibility-timeout", type=float, default=30.0)
    q.add_argument("--message-ttl", type=float)
    q.add_argument("--dead-letter-queue")
    q.add_argument("--max-attempts", type=int, default=5)
    q.add_argument("--overflow", default="reject",
                   choices=["reject", "drop_oldest", "drop_newest"])

    q = sub.add_parser("delete-queue")
    q.add_argument("name")
    q = sub.add_parser("purge")
    q.add_argument("name")

    e = sub.add_parser("create-exchange")
    e.add_argument("name")
    e.add_argument("--type", default="direct",
                   choices=["direct", "topic", "fanout"])
    e = sub.add_parser("bind")
    e.add_argument("exchange")
    e.add_argument("queue")
    e.add_argument("--pattern", default="")

    pub = sub.add_parser("publish")
    pub.add_argument("queue", nargs="?")
    pub.add_argument("payload", help="JSON value or plain string")
    pub.add_argument("--exchange")
    pub.add_argument("--routing-key", default="")
    pub.add_argument("--priority", type=int, default=5)
    pub.add_argument("--delay", default="0", help="e.g. 30s, 5m")
    pub.add_argument("--ttl", type=float)
    pub.add_argument("--dedup-key")

    con = sub.add_parser("consume")
    con.add_argument("queue")
    con.add_argument("--consumer-id", default="consumer-1")
    con.add_argument("--ack", action="store_true", help="ack immediately")
    con.add_argument("--limit", type=int, default=1)

    ack = sub.add_parser("ack")
    ack.add_argument("message_id")
    nack = sub.add_parser("nack")
    nack.add_argument("message_id")
    nack.add_argument("--no-requeue", action="store_true")

    peek = sub.add_parser("peek")
    peek.add_argument("queue")
    peek.add_argument("--limit", type=int, default=10)

    rep = sub.add_parser("report")
    rep.add_argument("--format", default="text",
                     choices=["text", "markdown", "json"])

    sub.add_parser("dead-letters")
    replay = sub.add_parser("replay")
    replay.add_argument("message_id")

    serve = sub.add_parser("serve")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8765)
    return p


def run_demo(out=print):
    broker = Broker.demo()
    broker.publish_to_exchange("events", "job.created",
                               {"task": "resize-image", "id": 1}, priority=8)
    broker.publish("jobs", {"task": "send-report", "id": 2}, priority=3,
                   dedup_key="report-2")
    broker.publish("jobs", {"task": "send-report", "id": 2}, priority=3,
                   dedup_key="report-2")  # deduplicated
    out("Published via topic exchange + direct queue (1 duplicate suppressed).")
    consumer = broker.consumer("jobs", "worker-1", prefetch=5)
    summary = consumer.process_available(
        lambda payload, msg: out(f"  processed {payload}"))
    out(f"Consumer summary: {summary}")
    audit = broker.consume("audit", "auditor-1")
    if audit:
        out(f"Audit copy received: {audit.message.payload}")
        broker.ack(audit.message.id)
    out("")
    out(report_text(broker.engine))
    return broker


def main(argv=None, out=print):
    args = build_parser().parse_args(argv)
    try:
        if args.command == "demo":
            run_demo(out)
            return 0
        broker = _load(args.db)
        cmd = args.command
        if cmd == "init":
            _save(broker, args.db)
            out(json.dumps({"initialised": args.db or "in-memory"}))
        elif cmd == "create-queue":
            cfg = broker.create_queue(
                args.name, max_length=args.max_length,
                visibility_timeout=args.visibility_timeout,
                message_ttl=args.message_ttl,
                dead_letter_queue=args.dead_letter_queue,
                max_attempts=args.max_attempts, overflow=args.overflow)
            out(json.dumps(cfg.to_dict(), indent=2))
        elif cmd == "delete-queue":
            out(json.dumps(broker.delete_queue(args.name)))
        elif cmd == "purge":
            out(json.dumps({"purged": broker.purge_queue(args.name)}))
        elif cmd == "list-queues":
            out(json.dumps(broker.list_queues(), indent=2))
        elif cmd == "create-exchange":
            out(json.dumps(broker.create_exchange(args.name, args.type).to_dict()))
        elif cmd == "bind":
            out(json.dumps(broker.bind(args.exchange, args.queue,
                                       args.pattern).to_dict()))
        elif cmd == "publish":
            payload = _json_arg(args.payload)
            kwargs = {"priority": args.priority,
                      "delay": parse_duration(args.delay), "ttl": args.ttl,
                      "dedup_key": args.dedup_key}
            if args.exchange:
                msgs = broker.publish_to_exchange(
                    args.exchange, args.routing_key, payload, **kwargs)
                out(json.dumps({"routed": len(msgs),
                                "ids": [m.id for m in msgs]}))
            else:
                if not args.queue:
                    raise MQError("queue is required without --exchange")
                msg = broker.publish(args.queue, payload, **kwargs)
                out(json.dumps({"message_id": msg.id if msg else None,
                                "dropped": msg is None}))
        elif cmd == "consume":
            deliveries = broker.consume_batch(args.queue, args.consumer_id,
                                              args.limit)
            for d in deliveries:
                out(json.dumps(d.to_dict()))
                if args.ack:
                    broker.ack(d.message.id)
            if not deliveries:
                out(json.dumps({"delivery": None}))
        elif cmd == "ack":
            broker.ack(args.message_id)
            out(json.dumps({"acked": args.message_id}))
        elif cmd == "nack":
            msg = broker.nack(args.message_id, requeue=not args.no_requeue)
            out(json.dumps(msg.to_dict()))
        elif cmd == "peek":
            out(json.dumps([m.to_dict() for m in
                            broker.peek(args.queue, args.limit)], indent=2))
        elif cmd == "stats":
            out(json.dumps(broker.stats(), indent=2))
        elif cmd == "health":
            out(json.dumps(broker.health(), indent=2))
        elif cmd == "maintenance":
            out(json.dumps(broker.maintenance()))
        elif cmd == "report":
            out({"text": report_text, "markdown": report_markdown,
                 "json": report_json}[args.format](broker.engine))
        elif cmd == "dead-letters":
            out(json.dumps({"summary": broker.dead_letters.summary(),
                            "items": [m.to_dict() for m in
                                      broker.dead_letters.list_dead()]},
                           indent=2))
        elif cmd == "replay":
            out(json.dumps(broker.dead_letters.replay(args.message_id).to_dict()))
        elif cmd == "serve":
            from .server import serve
            serve(broker, args.host, args.port)
            return 0
        _save(broker, args.db)
        return 0
    except MQError as exc:
        print(json.dumps(exc.to_dict()), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
