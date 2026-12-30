"""Lightweight Prometheus-compatible metrics registry for DE & Agent monitoring."""

from __future__ import annotations

import threading
import time
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Iterator


@dataclass
class _HistogramState:
    count: int = 0
    total: float = 0.0
    buckets: dict[float, int] = field(default_factory=dict)


_DEFAULT_LATENCY_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, float("inf"))


class MetricsRegistry:
    """Thread-safe metrics store exporting Prometheus text exposition format."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._histograms: dict[tuple[str, tuple[tuple[str, str], ...]], _HistogramState] = {}

    @staticmethod
    def _norm_labels(labels: dict[str, str] | None) -> tuple[tuple[str, str], ...]:
        if not labels:
            return ()
        return tuple(sorted((str(k), str(v)) for k, v in labels.items()))

    def inc(self, name: str, value: float = 1.0, labels: dict[str, str] | None = None) -> None:
        key = (name, self._norm_labels(labels))
        with self._lock:
            self._counters[key] += value

    def set_gauge(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        key = (name, self._norm_labels(labels))
        with self._lock:
            self._gauges[key] = value

    def observe(
        self,
        name: str,
        value: float,
        labels: dict[str, str] | None = None,
        buckets: tuple[float, ...] = _DEFAULT_LATENCY_BUCKETS,
    ) -> None:
        key = (name, self._norm_labels(labels))
        with self._lock:
            state = self._histograms.get(key)
            if state is None:
                state = _HistogramState(buckets={b: 0 for b in buckets})
                self._histograms[key] = state
            state.count += 1
            state.total += value
            for b in state.buckets:
                if value <= b:
                    state.buckets[b] += 1

    @contextmanager
    def timer(self, name: str, labels: dict[str, str] | None = None) -> Iterator[None]:
        t0 = time.perf_counter()
        try:
            yield
        finally:
            self.observe(name, time.perf_counter() - t0, labels=labels)

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "counters": {f"{k[0]}{dict(k[1])}": v for k, v in self._counters.items()},
                "gauges": {f"{k[0]}{dict(k[1])}": v for k, v in self._gauges.items()},
                "histograms": {
                    f"{k[0]}{dict(k[1])}": {
                        "count": s.count,
                        "sum": round(s.total, 6),
                        "avg": round(s.total / s.count, 6) if s.count else 0.0,
                    }
                    for k, s in self._histograms.items()
                },
            }

    def render_prometheus(self) -> str:
        """Render all metrics in Prometheus text exposition format."""
        lines: list[str] = []

        def fmt_labels(lbls: tuple[tuple[str, str], ...], extra: tuple[str, str] | None = None) -> str:
            items = list(lbls)
            if extra is not None:
                items.append(extra)
            if not items:
                return ""
            parts = [f'{k}="{v.replace(chr(34), chr(92) + chr(34))}"' for k, v in items]
            return "{" + ",".join(parts) + "}"

        with self._lock:
            for (name, lbls), val in sorted(self._counters.items()):
                lines.append(f"{name}{fmt_labels(lbls)} {val}")
            for (name, lbls), val in sorted(self._gauges.items()):
                lines.append(f"{name}{fmt_labels(lbls)} {val}")
            for (name, lbls), state in sorted(self._histograms.items()):
                for b, cnt in sorted(state.buckets.items()):
                    le = "+Inf" if b == float("inf") else str(b)
                    lines.append(f"{name}_bucket{fmt_labels(lbls, ('le', le))} {cnt}")
                lines.append(f"{name}_sum{fmt_labels(lbls)} {state.total:.6f}")
                lines.append(f"{name}_count{fmt_labels(lbls)} {state.count}")
        return "\n".join(lines) + ("\n" if lines else "")

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._histograms.clear()


_GLOBAL_METRICS = MetricsRegistry()


def get_metrics() -> MetricsRegistry:
    return _GLOBAL_METRICS
