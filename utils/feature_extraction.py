"""
Turns a stream of raw log events into fixed-length numeric feature vectors,
one per (service, window) pair. Used by:
  - consumer/anomaly_consumer.py  (real-time scoring)
  - model/train_model.py          (training data generation)
  - benchmark/compare_baseline.py (feeding the same windows to both detectors)

Feature vector (5 dims), in this fixed order:
  [error_rate, avg_latency_ms, p95_latency_ms, request_rate_per_sec, unique_endpoint_ratio]
"""
from collections import deque
from dataclasses import dataclass, field
import statistics
import time

FEATURE_NAMES = [
    "error_rate",
    "avg_latency_ms",
    "p95_latency_ms",
    "request_rate_per_sec",
    "unique_endpoint_ratio",
]


@dataclass
class LogEvent:
    timestamp: float
    service: str
    endpoint: str
    status_code: int
    latency_ms: float

    @property
    def is_error(self) -> bool:
        return self.status_code >= 500


def compute_features(events: list[LogEvent], window_seconds: float) -> list[float] | None:
    """Compute a feature vector from a list of LogEvents that fall in one window.
    Returns None if there isn't enough data to trust the window."""
    if not events:
        return None

    n = len(events)
    error_rate = sum(1 for e in events if e.is_error) / n
    latencies = sorted(e.latency_ms for e in events)
    avg_latency = statistics.fmean(latencies)
    p95_idx = min(int(0.95 * len(latencies)), len(latencies) - 1)
    p95_latency = latencies[p95_idx]
    request_rate = n / window_seconds
    unique_endpoints = len(set(e.endpoint for e in events))
    unique_endpoint_ratio = unique_endpoints / n

    return [error_rate, avg_latency, p95_latency, request_rate, unique_endpoint_ratio]


class SlidingWindowAggregator:
    """Keeps a rolling buffer of recent events per service and emits a feature
    vector whenever `slide_seconds` have elapsed, using the last `window_seconds`
    of data. This is the "consumers extract structured features ... in real time"
    piece — one instance lives inside each Kafka consumer process."""

    def __init__(self, window_seconds: float, slide_seconds: float, min_events: int = 1):
        self.window_seconds = window_seconds
        self.slide_seconds = slide_seconds
        self.min_events = min_events
        self._buffers: dict[str, deque[LogEvent]] = {}
        self._last_emit: dict[str, float] = {}

    def add_event(self, event: LogEvent) -> list[tuple[str, list[float]]]:
        """Add an event; returns a list of (service, feature_vector) pairs that
        became ready to emit as a result (usually 0 or 1)."""
        buf = self._buffers.setdefault(event.service, deque())
        buf.append(event)

        cutoff = event.timestamp - self.window_seconds
        while buf and buf[0].timestamp < cutoff:
            buf.popleft()

        ready = []
        last_emit = self._last_emit.get(event.service, 0)
        if event.timestamp - last_emit >= self.slide_seconds and len(buf) >= self.min_events:
            features = compute_features(list(buf), self.window_seconds)
            if features is not None:
                ready.append((event.service, features))
                self._last_emit[event.service] = event.timestamp
        return ready
