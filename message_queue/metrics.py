"""Counters, gauges and latency samples with a JSON snapshot."""
import threading
import time
from collections import Counter, defaultdict, deque

from .utils import percentile

COUNTERS = ("published", "routed", "delivered", "acked", "nacked", "rejected",
            "dead_lettered", "expired", "deduplicated", "dropped", "redelivered",
            "unroutable")


class Metrics:
    def __init__(self, sample_size=1000):
        self._counters = Counter()
        self._per_queue = defaultdict(Counter)
        self._latencies = deque(maxlen=sample_size)
        self._started = time.time()
        self._lock = threading.Lock()

    def inc(self, name, queue=None, amount=1):
        with self._lock:
            self._counters[name] += amount
            if queue:
                self._per_queue[queue][name] += amount

    def observe_latency(self, seconds):
        with self._lock:
            self._latencies.append(float(seconds))

    def get(self, name, queue=None):
        if queue:
            return self._per_queue[queue][name]
        return self._counters[name]

    def snapshot(self):
        with self._lock:
            counters = {name: self._counters[name] for name in COUNTERS}
            counters.update({k: v for k, v in self._counters.items()
                             if k not in counters})
            lat = list(self._latencies)
            per_queue = {q: dict(c) for q, c in sorted(self._per_queue.items())}
        uptime = max(0.001, time.time() - self._started)
        return {
            "counters": counters,
            "per_queue": per_queue,
            "uptime_seconds": round(uptime, 3),
            "publish_rate_per_sec": round(counters["published"] / uptime, 4),
            "ack_ratio": round(counters["acked"] / counters["delivered"], 4)
            if counters["delivered"] else None,
            "latency_seconds": {
                "samples": len(lat),
                "p50": round(percentile(lat, 50), 6),
                "p95": round(percentile(lat, 95), 6),
                "p99": round(percentile(lat, 99), 6),
                "max": round(max(lat), 6) if lat else 0.0,
            },
        }

    def reset(self):
        with self._lock:
            self._counters.clear()
            self._per_queue.clear()
            self._latencies.clear()
            self._started = time.time()

    def to_dict(self):
        return {"counters": dict(self._counters),
                "per_queue": {q: dict(c) for q, c in self._per_queue.items()}}

    @classmethod
    def from_dict(cls, d):
        m = cls()
        m._counters.update(d.get("counters", {}))
        for q, c in d.get("per_queue", {}).items():
            m._per_queue[q].update(c)
        return m
