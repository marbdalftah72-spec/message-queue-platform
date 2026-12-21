"""Core domain models: messages, queues, exchanges, bindings."""
from dataclasses import asdict, dataclass, field
from enum import Enum

from .utils import new_id, now_ts
from .validation import (validate_exchange_name, validate_exchange_type,
                         validate_headers, validate_name, validate_overflow,
                         validate_pattern, validate_payload, validate_priority,
                         validate_queue_name, validate_routing_key)


class MessageStatus(str, Enum):
    READY = "ready"
    SCHEDULED = "scheduled"
    IN_FLIGHT = "in_flight"
    ACKED = "acked"
    DEAD = "dead"


class Priority:
    LOW = 1
    NORMAL = 5
    HIGH = 8
    CRITICAL = 9


@dataclass
class Message:
    queue: str
    payload: object = None
    id: str = field(default_factory=lambda: new_id("msg"))
    headers: dict = field(default_factory=dict)
    priority: int = Priority.NORMAL
    status: MessageStatus = MessageStatus.READY
    created_at: float = field(default_factory=now_ts)
    available_at: float = 0.0
    expires_at: float = None
    visible_until: float = None
    attempts: int = 0
    max_attempts: int = 5
    consumer_id: str = None
    dedup_key: str = None
    routing_key: str = ""
    exchange: str = None
    correlation_id: str = None
    reply_to: str = None
    sequence: int = 0
    size_bytes: int = 0
    dead_reason: str = None
    original_queue: str = None

    def __post_init__(self):
        validate_queue_name(self.queue)
        self.headers = validate_headers(self.headers)
        self.priority = validate_priority(self.priority)
        self.routing_key = validate_routing_key(self.routing_key)
        if isinstance(self.status, str):
            self.status = MessageStatus(self.status)
        if not self.available_at:
            self.available_at = self.created_at
        if self.size_bytes == 0:
            self.size_bytes = validate_payload(self.payload)
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")

    @property
    def is_ready(self):
        return self.status in (MessageStatus.READY, MessageStatus.SCHEDULED)

    def age(self, at=None):
        return (at or now_ts()) - self.created_at

    def to_dict(self):
        d = asdict(self)
        d["status"] = self.status.value
        return d

    @classmethod
    def from_dict(cls, d):
        d = dict(d)
        d["status"] = MessageStatus(d.get("status", "ready"))
        known = {f for f in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in d.items() if k in known})


@dataclass
class QueueConfig:
    name: str
    max_length: int = None
    visibility_timeout: float = 30.0
    message_ttl: float = None
    dead_letter_queue: str = None
    max_attempts: int = 5
    durable: bool = True
    overflow: str = "reject"
    max_payload_bytes: int = 1_048_576

    def __post_init__(self):
        validate_queue_name(self.name)
        validate_overflow(self.overflow)
        if self.dead_letter_queue:
            validate_queue_name(self.dead_letter_queue)
            if self.dead_letter_queue == self.name:
                raise ValueError("a queue cannot be its own dead-letter queue")
        if self.max_length is not None and self.max_length <= 0:
            raise ValueError("max_length must be positive")
        if self.visibility_timeout <= 0:
            raise ValueError("visibility_timeout must be positive")
        if self.message_ttl is not None and self.message_ttl <= 0:
            raise ValueError("message_ttl must be positive")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, d):
        known = {f for f in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in d.items() if k in known})


@dataclass
class Exchange:
    name: str
    type: str = "direct"
    durable: bool = True

    def __post_init__(self):
        validate_exchange_name(self.name)
        validate_exchange_type(self.type)

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, d):
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


@dataclass
class Binding:
    exchange: str
    queue: str
    pattern: str = ""

    def __post_init__(self):
        validate_exchange_name(self.exchange)
        validate_queue_name(self.queue)
        self.pattern = validate_pattern(self.pattern)

    def key(self):
        return (self.exchange, self.queue, self.pattern)

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, d):
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


@dataclass
class Delivery:
    """A message handed to a consumer, with its delivery tag."""
    message: Message
    delivery_tag: str
    redelivered: bool = False

    def to_dict(self):
        return {"delivery_tag": self.delivery_tag, "redelivered": self.redelivered,
                "message": self.message.to_dict()}


def validate_consumer_id(value):
    return validate_name(value, "consumer_id")
