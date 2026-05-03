import time
from collections import deque
from dataclasses import dataclass
from threading import Lock


@dataclass(frozen=True)
class MetricsSnapshot:
    total_requests: int
    allowed_requests: int
    rejected_requests: int
    requests_per_second: float
    rejection_rate: float
    average_latency_ms: float


class MetricsCollector:
    def __init__(self, rps_window_seconds: int = 60, latency_sample_size: int = 10000) -> None:
        self.rps_window_seconds = rps_window_seconds
        self._lock = Lock()
        self._request_timestamps: deque[float] = deque()
        self._latencies_ms: deque[float] = deque(maxlen=latency_sample_size)
        self._total_requests = 0
        self._allowed_requests = 0
        self._rejected_requests = 0

    def record(self, allowed: bool, latency_ms: float) -> None:
        now = time.monotonic()
        with self._lock:
            self._total_requests += 1
            if allowed:
                self._allowed_requests += 1
            else:
                self._rejected_requests += 1

            self._request_timestamps.append(now)
            self._latencies_ms.append(latency_ms)
            self._prune(now)

    def snapshot(self) -> MetricsSnapshot:
        now = time.monotonic()
        with self._lock:
            self._prune(now)
            total = self._total_requests
            rejected = self._rejected_requests
            sample_count = len(self._latencies_ms)
            avg_latency = sum(self._latencies_ms) / sample_count if sample_count else 0.0
            rps = len(self._request_timestamps) / self.rps_window_seconds

            return MetricsSnapshot(
                total_requests=total,
                allowed_requests=self._allowed_requests,
                rejected_requests=rejected,
                requests_per_second=round(rps, 2),
                rejection_rate=round(rejected / total, 4) if total else 0.0,
                average_latency_ms=round(avg_latency, 3),
            )

    def _prune(self, now: float) -> None:
        cutoff = now - self.rps_window_seconds
        while self._request_timestamps and self._request_timestamps[0] < cutoff:
            self._request_timestamps.popleft()


metrics_collector = MetricsCollector()
