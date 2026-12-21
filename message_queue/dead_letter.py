"""Dead-letter inspection and replay."""
from collections import Counter

from .errors import NotFoundError, StateError
from .models import MessageStatus
from .utils import now_ts


class DeadLetterManager:
    def __init__(self, engine):
        self.engine = engine

    def list_dead(self, queue=None, limit=100):
        out = []
        for name, msgs in sorted(self.engine.messages.items()):
            if queue and name != queue:
                continue
            for msg in msgs:
                is_dlq_copy = msg.original_queue is not None
                if msg.status == MessageStatus.DEAD or is_dlq_copy:
                    out.append(msg)
        out.sort(key=lambda m: m.sequence)
        return out[:limit]

    def summary(self):
        dead = self.list_dead(limit=10 ** 9)
        return {
            "total": len(dead),
            "by_reason": dict(Counter(m.dead_reason or "unknown" for m in dead)),
            "by_original_queue": dict(Counter(
                m.original_queue or m.queue for m in dead)),
        }

    def replay(self, message_id, *, target_queue=None, reset_attempts=True, at=None):
        """Move a dead message back to a live queue for reprocessing."""
        at = at if at is not None else now_ts()
        msg = self.engine.get_message(message_id)
        if msg.status != MessageStatus.DEAD and msg.original_queue is None:
            raise StateError("only dead-lettered messages can be replayed")
        target = target_queue or msg.original_queue or msg.queue
        self.engine.get_queue(target)
        self.engine.messages[msg.queue] = [
            m for m in self.engine.messages[msg.queue] if m.id != msg.id]
        msg.queue = target
        msg.original_queue = None
        msg.dead_reason = None
        msg.status = MessageStatus.READY
        msg.available_at = at
        msg.expires_at = None
        msg.consumer_id = None
        msg.visible_until = None
        if reset_attempts:
            msg.attempts = 0
        msg.headers = {k: v for k, v in msg.headers.items()
                       if not k.startswith("x-dead") and k != "x-original-queue"}
        self.engine.messages[target].append(msg)
        return msg

    def replay_all(self, queue=None, **kwargs):
        replayed = []
        for msg in list(self.list_dead(queue=queue, limit=10 ** 9)):
            try:
                replayed.append(self.replay(msg.id, **kwargs))
            except (NotFoundError, StateError):
                continue
        return replayed

    def discard(self, message_id):
        msg = self.engine.get_message(message_id)
        if msg.status != MessageStatus.DEAD and msg.original_queue is None:
            raise StateError("only dead-lettered messages can be discarded")
        self.engine._remove(msg)
        return True
