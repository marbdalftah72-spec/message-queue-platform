"""Message Queue Platform - a dependency-free broker in pure Python.

Public surface: Broker (facade), BrokerAPI (JSON API), Producer/Consumer
clients, models, config, auth tokens, metrics and reporting helpers.
"""
from .api import BrokerAPI
from .auth import Role, TokenManager, can, require
from .broker import Broker
from .config import BrokerConfig
from .consumer import Consumer, ConsumerGroup
from .dead_letter import DeadLetterManager
from .errors import (AuthenticationError, AuthorizationError, ConflictError,
                     MessageTooLargeError, MQError, NotFoundError,
                     PersistenceError, QueueFullError, RoutingError, StateError,
                     ValidationError)
from .metrics import Metrics
from .models import (Binding, Delivery, Exchange, Message, MessageStatus,
                     Priority, QueueConfig)
from .producer import Producer
from .queue_engine import QueueEngine
from .reporting import build_report, health, report_markdown, report_text
from .routing import match_topic
from .scheduler import BackoffPolicy, DelayedScheduler

__version__ = "1.0.0"

__all__ = [
    "Broker", "BrokerAPI", "BrokerConfig", "QueueEngine", "Producer",
    "Consumer", "ConsumerGroup", "DeadLetterManager", "TokenManager", "Role",
    "can", "require", "Message", "MessageStatus", "Priority", "QueueConfig",
    "Exchange", "Binding", "Delivery", "Metrics", "BackoffPolicy",
    "DelayedScheduler", "match_topic", "build_report", "health",
    "report_text", "report_markdown", "MQError", "ValidationError",
    "NotFoundError", "ConflictError", "QueueFullError", "MessageTooLargeError",
    "AuthenticationError", "AuthorizationError", "StateError",
    "PersistenceError", "RoutingError", "__version__",
]
