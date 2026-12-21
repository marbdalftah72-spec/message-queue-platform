"""Canonical JSON envelopes, checksums and payload codecs."""
import base64
import hashlib
import json

from .errors import ValidationError
from .models import Message

VERSION = 1


def canonical_json(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"))


def checksum(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def encode_envelope(message):
    body = message.to_dict()
    envelope = {"version": VERSION, "kind": "message", "body": body}
    envelope["checksum"] = checksum(canonical_json(body))
    return canonical_json(envelope)


def decode_envelope(text):
    try:
        envelope = json.loads(text)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"envelope is not valid JSON: {exc}") from exc
    if not isinstance(envelope, dict) or envelope.get("kind") != "message":
        raise ValidationError("envelope kind must be 'message'")
    if envelope.get("version") != VERSION:
        raise ValidationError(f"unsupported envelope version {envelope.get('version')}")
    body = envelope.get("body") or {}
    if envelope.get("checksum") != checksum(canonical_json(body)):
        raise ValidationError("envelope checksum mismatch")
    return Message.from_dict(body)


def encode_payload(payload):
    return base64.b64encode(canonical_json(payload).encode("utf-8")).decode("ascii")


def decode_payload(text):
    try:
        return json.loads(base64.b64decode(text.encode("ascii")).decode("utf-8"))
    except Exception as exc:
        raise ValidationError(f"payload is not valid base64 JSON: {exc}") from exc
