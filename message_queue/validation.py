"""Input validation. Every public entry point funnels through here."""
import json
import re

from .errors import MessageTooLargeError, ValidationError

_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]{0,127}$")
MAX_PAYLOAD_BYTES = 1_048_576
MAX_HEADERS = 64
EXCHANGE_TYPES = ("direct", "topic", "fanout")
OVERFLOW_POLICIES = ("reject", "drop_oldest", "drop_newest")


def validate_name(value, field="name"):
    if not isinstance(value, str) or not _NAME.match(value):
        raise ValidationError(
            f"{field} must match [A-Za-z0-9._-] and be 1-128 chars",
            details={"field": field, "value": repr(value)[:80]})
    return value


def validate_queue_name(value):
    return validate_name(value, "queue")


def validate_exchange_name(value):
    return validate_name(value, "exchange")


def validate_routing_key(value, *, allow_wildcards=False):
    if value is None:
        return ""
    if not isinstance(value, str) or len(value) > 255:
        raise ValidationError("routing_key must be a string <= 255 chars")
    if value == "":
        return value
    for word in value.split("."):
        if word == "":
            raise ValidationError("routing_key contains an empty word")
        if not allow_wildcards and word in ("*", "#"):
            raise ValidationError("wildcards are not allowed in a routing key")
        if allow_wildcards and word not in ("*", "#") and ("*" in word or "#" in word):
            raise ValidationError("wildcards must occupy a whole word")
    return value


def validate_pattern(value):
    return validate_routing_key(value, allow_wildcards=True)


def validate_priority(value):
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 9:
        raise ValidationError("priority must be an integer in [0, 9]",
                              details={"value": repr(value)})
    return value


def validate_non_negative(value, field):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        raise ValidationError(f"{field} must be a number >= 0")
    return float(value)


def validate_positive_int(value, field, *, allow_none=True):
    if value is None and allow_none:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValidationError(f"{field} must be a positive integer")
    return value


def validate_headers(headers):
    if headers is None:
        return {}
    if not isinstance(headers, dict):
        raise ValidationError("headers must be an object")
    if len(headers) > MAX_HEADERS:
        raise ValidationError(f"at most {MAX_HEADERS} headers allowed")
    out = {}
    for k, v in headers.items():
        if not isinstance(k, str) or not k:
            raise ValidationError("header names must be non-empty strings")
        if not isinstance(v, (str, int, float, bool)) and v is not None:
            raise ValidationError(f"header {k!r} must be a scalar")
        out[k] = v
    return out


def payload_size(payload):
    try:
        return len(json.dumps(payload, ensure_ascii=False, separators=(",", ":"),
                              sort_keys=True).encode("utf-8"))
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"payload is not JSON serialisable: {exc}") from exc


def validate_payload(payload, max_bytes=MAX_PAYLOAD_BYTES):
    size = payload_size(payload)
    if size > max_bytes:
        raise MessageTooLargeError(
            f"payload is {size} bytes, limit is {max_bytes}",
            details={"size": size, "limit": max_bytes})
    return size


def validate_exchange_type(value):
    if value not in EXCHANGE_TYPES:
        raise ValidationError(f"exchange type must be one of {EXCHANGE_TYPES}")
    return value


def validate_overflow(value):
    if value not in OVERFLOW_POLICIES:
        raise ValidationError(f"overflow must be one of {OVERFLOW_POLICIES}")
    return value
