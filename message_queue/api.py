"""Transport-agnostic JSON API: handle(method, path, body) -> (status, dict).

The HTTP server in ``server.py`` is a thin shell over this, so the whole
API surface is testable without sockets.
"""
from urllib.parse import parse_qs, urlparse

from .errors import MQError, NotFoundError, ValidationError
from .reporting import build_report, health


class BrokerAPI:
    def __init__(self, broker, token_manager=None):
        self.broker = broker
        self.tokens = token_manager

    # -- helpers ----------------------------------------------------------
    def _require(self, headers, action):
        if self.tokens is None:
            return None
        token = (headers or {}).get("authorization", "")
        if token.lower().startswith("bearer "):
            token = token[7:]
        return self.tokens.verify(token, action=action)

    @staticmethod
    def _body(body):
        if body is None:
            return {}
        if not isinstance(body, dict):
            raise ValidationError("request body must be a JSON object")
        return body

    @staticmethod
    def _need(body, field):
        if field not in body or body[field] in (None, ""):
            raise ValidationError(f"field {field!r} is required")
        return body[field]

    # -- routing ----------------------------------------------------------
    def handle(self, method, path, body=None, headers=None):
        try:
            return self._dispatch(method.upper(), path, self._body(body), headers)
        except MQError as exc:
            status = {"not_found": 404, "conflict": 409, "queue_full": 429,
                      "authentication_error": 401, "authorization_error": 403,
                      "validation_error": 400, "message_too_large": 413,
                      "invalid_state": 409, "routing_error": 422}.get(exc.code, 400)
            return status, exc.to_dict()
        except Exception as exc:  # never leak a stack trace to clients
            return 500, {"error": "internal_error", "message": str(exc)}

    def _dispatch(self, method, path, body, headers):
        parsed = urlparse(path)
        parts = [p for p in parsed.path.split("/") if p]
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        b = self.broker

        if parts == ["health"] and method == "GET":
            return 200, health(b.engine)
        if parts == ["metrics"] and method == "GET":
            self._require(headers, "read")
            return 200, b.metrics()
        if parts == ["report"] and method == "GET":
            self._require(headers, "read")
            return 200, build_report(b.engine)
        if parts == ["queues"] and method == "GET":
            self._require(headers, "read")
            return 200, {"queues": b.list_queues()}
        if parts == ["queues"] and method == "POST":
            self._require(headers, "admin")
            name = self._need(body, "name")
            cfg = b.create_queue(name, **{k: v for k, v in body.items()
                                          if k != "name"})
            return 201, {"queue": cfg.to_dict()}
        if len(parts) == 2 and parts[0] == "queues" and method == "GET":
            self._require(headers, "read")
            return 200, b.queue_stats(parts[1])
        if len(parts) == 2 and parts[0] == "queues" and method == "DELETE":
            self._require(headers, "admin")
            return 200, b.delete_queue(parts[1])
        if len(parts) == 3 and parts[0] == "queues" and parts[2] == "purge" \
                and method == "POST":
            self._require(headers, "admin")
            return 200, {"purged": b.purge_queue(parts[1])}
        if parts == ["exchanges"] and method == "POST":
            self._require(headers, "admin")
            ex = b.create_exchange(self._need(body, "name"),
                                   body.get("type", "direct"))
            return 201, {"exchange": ex.to_dict()}
        if parts == ["bindings"] and method == "POST":
            self._require(headers, "admin")
            binding = b.bind(self._need(body, "exchange"),
                             self._need(body, "queue"),
                             body.get("pattern", ""))
            return 201, {"binding": binding.to_dict()}
        if parts == ["publish"] and method == "POST":
            self._require(headers, "publish")
            kwargs = {k: body[k] for k in
                      ("priority", "headers", "delay", "ttl", "dedup_key",
                       "correlation_id", "reply_to", "max_attempts")
                      if k in body}
            if "exchange" in body:
                msgs = b.publish_to_exchange(body["exchange"],
                                             body.get("routing_key", ""),
                                             body.get("payload"), **kwargs)
                return 202, {"routed": len(msgs),
                             "messages": [m.to_dict() for m in msgs]}
            msg = b.publish(self._need(body, "queue"), body.get("payload"),
                            **kwargs)
            if msg is None:
                return 202, {"dropped": True}
            return 202, {"message": msg.to_dict()}
        if parts == ["consume"] and method == "POST":
            self._require(headers, "consume")
            delivery = b.consume(self._need(body, "queue"),
                                 body.get("consumer_id", "consumer-1"))
            if delivery is None:
                return 204, {"delivery": None}
            return 200, {"delivery": delivery.to_dict()}
        if parts == ["ack"] and method == "POST":
            self._require(headers, "consume")
            b.ack(self._need(body, "message_id"))
            return 200, {"acked": body["message_id"]}
        if parts == ["nack"] and method == "POST":
            self._require(headers, "consume")
            msg = b.nack(self._need(body, "message_id"),
                         requeue=body.get("requeue", True))
            return 200, {"message": msg.to_dict()}
        if parts == ["dead-letters"] and method == "GET":
            self._require(headers, "read")
            dead = b.dead_letters.list_dead(queue=query.get("queue"))
            return 200, {"dead_letters": [m.to_dict() for m in dead],
                         "summary": b.dead_letters.summary()}
        if parts == ["dead-letters", "replay"] and method == "POST":
            self._require(headers, "admin")
            msg = b.dead_letters.replay(self._need(body, "message_id"),
                                        target_queue=body.get("target_queue"))
            return 200, {"message": msg.to_dict()}
        if parts == ["maintenance"] and method == "POST":
            self._require(headers, "admin")
            return 200, b.maintenance()
        raise NotFoundError(f"no route for {method} {parsed.path}")
