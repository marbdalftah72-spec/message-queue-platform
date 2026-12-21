"""Typed errors for the message queue platform."""


class MQError(Exception):
    """Base error; ``code`` is stable for API clients."""
    code = "mq_error"

    def __init__(self, message, *, details=None):
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def to_dict(self):
        return {"error": self.code, "message": self.message, "details": self.details}


class ValidationError(MQError):
    code = "validation_error"


class NotFoundError(MQError):
    code = "not_found"


class ConflictError(MQError):
    code = "conflict"


class QueueFullError(MQError):
    code = "queue_full"


class MessageTooLargeError(ValidationError):
    code = "message_too_large"


class AuthenticationError(MQError):
    code = "authentication_error"


class AuthorizationError(MQError):
    code = "authorization_error"


class StateError(MQError):
    code = "invalid_state"


class PersistenceError(MQError):
    code = "persistence_error"


class RoutingError(MQError):
    code = "routing_error"
