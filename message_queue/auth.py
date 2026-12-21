"""API tokens with hashed storage and role-based permissions.

Tokens are issued from a caller-supplied signing key; no credential is
baked into the source. Only SHA-256 digests of issued tokens are kept.
"""
import hashlib
import hmac
import secrets
import time
from enum import Enum

from .errors import AuthenticationError, AuthorizationError, ValidationError


class Role(str, Enum):
    ADMIN = "admin"
    PRODUCER = "producer"
    CONSUMER = "consumer"
    READONLY = "readonly"


PERMISSIONS = {
    Role.ADMIN: {"publish", "consume", "admin", "read"},
    Role.PRODUCER: {"publish", "read"},
    Role.CONSUMER: {"consume", "read"},
    Role.READONLY: {"read"},
}


def can(role, action):
    return action in PERMISSIONS.get(Role(role), set())


def require(role, action):
    if not can(role, action):
        raise AuthorizationError(f"role {role} may not perform {action}",
                                 details={"role": str(role), "action": action})


class TokenManager:
    def __init__(self, signing_key):
        if not signing_key or len(str(signing_key)) < 8:
            raise ValidationError("signing_key must be at least 8 characters")
        self._key = str(signing_key).encode("utf-8")
        self._tokens = {}  # digest -> record

    def _digest(self, token):
        return hmac.new(self._key, token.encode("utf-8"), hashlib.sha256).hexdigest()

    def issue(self, subject, role, ttl_seconds=3600):
        if not subject:
            raise ValidationError("subject is required")
        role = Role(role)
        token = "mq_" + secrets.token_urlsafe(32)
        self._tokens[self._digest(token)] = {
            "subject": subject, "role": role.value,
            "issued_at": time.time(), "expires_at": time.time() + ttl_seconds,
            "revoked": False}
        return token

    def verify(self, token, *, action=None, at=None):
        if not token or not isinstance(token, str):
            raise AuthenticationError("missing token")
        record = self._tokens.get(self._digest(token))
        if record is None or record["revoked"]:
            raise AuthenticationError("invalid token")
        if (at or time.time()) > record["expires_at"]:
            raise AuthenticationError("token expired")
        if action:
            require(record["role"], action)
        return dict(record)

    def revoke(self, token):
        record = self._tokens.get(self._digest(token))
        if record is None:
            return False
        record["revoked"] = True
        return True

    def active_count(self, at=None):
        now = at or time.time()
        return sum(1 for r in self._tokens.values()
                   if not r["revoked"] and r["expires_at"] > now)
