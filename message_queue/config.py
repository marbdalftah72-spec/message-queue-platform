"""Broker configuration loaded from dicts, JSON files or environment."""
import json
import os
from dataclasses import asdict, dataclass

from .errors import ValidationError
from .scheduler import BackoffPolicy


@dataclass
class BrokerConfig:
    default_visibility_timeout: float = 30.0
    default_max_attempts: int = 5
    max_payload_bytes: int = 1_048_576
    dedup_window_seconds: float = 3600.0
    backoff_base: float = 1.0
    backoff_factor: float = 2.0
    backoff_cap: float = 300.0
    auto_create_queues: bool = False
    dead_letter_suffix: str = ".dlq"

    def __post_init__(self):
        if self.default_visibility_timeout <= 0:
            raise ValidationError("default_visibility_timeout must be positive")
        if self.default_max_attempts < 1:
            raise ValidationError("default_max_attempts must be >= 1")
        if self.max_payload_bytes <= 0:
            raise ValidationError("max_payload_bytes must be positive")
        if self.dedup_window_seconds < 0:
            raise ValidationError("dedup_window_seconds must be >= 0")
        if not self.dead_letter_suffix:
            raise ValidationError("dead_letter_suffix must not be empty")

    def backoff_policy(self):
        return BackoffPolicy(self.backoff_base, self.backoff_factor, self.backoff_cap)

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict):
            raise ValidationError("config must be an object")
        unknown = set(data) - {f for f in cls.__dataclass_fields__}
        if unknown:
            raise ValidationError(f"unknown config keys: {sorted(unknown)}")
        return cls(**data)

    @classmethod
    def from_json_file(cls, path):
        with open(path, encoding="utf-8") as fh:
            return cls.from_dict(json.load(fh))

    @classmethod
    def from_env(cls, prefix="MQ_", environ=None):
        env = environ if environ is not None else os.environ
        data = {}
        for name in cls.__dataclass_fields__:
            raw = env.get(prefix + name.upper())
            if raw is None:
                continue
            field_type = cls.__dataclass_fields__[name].type
            if field_type is bool or name == "auto_create_queues":
                data[name] = raw.lower() in ("1", "true", "yes", "on")
            elif name in ("default_max_attempts", "max_payload_bytes"):
                data[name] = int(raw)
            elif name == "dead_letter_suffix":
                data[name] = raw
            else:
                data[name] = float(raw)
        return cls.from_dict(data)
