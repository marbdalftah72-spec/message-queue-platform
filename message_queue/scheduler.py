"""Delayed delivery and retry back-off policy."""
import heapq
import random

from .utils import clamp


class BackoffPolicy:
    """Exponential back-off with optional deterministic jitter."""

    def __init__(self, base=1.0, factor=2.0, cap=300.0, jitter=0.0, seed=None):
        if base < 0 or factor < 1 or cap <= 0:
            raise ValueError("invalid backoff parameters")
        if not 0 <= jitter <= 1:
            raise ValueError("jitter must be in [0, 1]")
        self.base, self.factor, self.cap, self.jitter = base, factor, cap, jitter
        self._rng = random.Random(seed)

    def delay_for(self, attempt):
        """Delay before retry number ``attempt`` (1-based)."""
        if attempt < 1:
            raise ValueError("attempt is 1-based")
        delay = min(self.cap, self.base * (self.factor ** (attempt - 1)))
        if self.jitter:
            delay *= 1.0 + self._rng.uniform(-self.jitter, self.jitter)
        return max(0.0, delay)

    def schedule(self, attempts):
        return [self.delay_for(i) for i in range(1, attempts + 1)]

    def total(self, attempts):
        return sum(self.schedule(attempts))


class DelayedScheduler:
    """Min-heap of (available_at, sequence, message_id)."""

    def __init__(self):
        self._heap = []
        self._seq = 0
        self._cancelled = set()

    def schedule(self, message_id, available_at):
        self._seq += 1
        heapq.heappush(self._heap, (available_at, self._seq, message_id))
        return message_id

    def cancel(self, message_id):
        self._cancelled.add(message_id)

    def due(self, at):
        out = []
        while self._heap and self._heap[0][0] <= at:
            _, _, mid = heapq.heappop(self._heap)
            if mid not in self._cancelled:
                out.append(mid)
            self._cancelled.discard(mid)
        return out

    def next_due_at(self):
        while self._heap and self._heap[0][2] in self._cancelled:
            heapq.heappop(self._heap)
        return self._heap[0][0] if self._heap else None

    def __len__(self):
        return sum(1 for _, _, m in self._heap if m not in self._cancelled)


def visibility_deadline(now, timeout, attempt=1, policy=None):
    extra = policy.delay_for(attempt) if policy else 0.0
    return now + clamp(timeout, 0.1, 86400) + extra
