"""Low-cardinality in-process observability counters/histograms for ingestion (TASK 2.4).

SECURITY: Labels are strictly bounded enums/identifiers (``file_format``,
``outcome``, ``layer``, ``kid``). Never label by ``storage_key``, filename,
``workspace_id``, ``dataset_version_id``, tokens, or arbitrary error messages.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class IngestionMetricsRegistry:
    """Thread-safe low-cardinality metrics registry exposed safely in diagnostics."""

    _lock: threading.Lock = field(default_factory=threading.Lock)
    _counters: dict[tuple[str, tuple[tuple[str, str], ...]], int] = field(default_factory=dict)
    _sums: dict[tuple[str, tuple[tuple[str, str], ...]], float] = field(default_factory=dict)
    _counts: dict[tuple[str, tuple[tuple[str, str], ...]], int] = field(default_factory=dict)

    def inc(self, name: str, value: int = 1, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._counters[key] = self._counters.get(key, 0) + value

    def observe(self, name: str, value: float, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._sums[key] = self._sums.get(key, 0.0) + float(value)
            self._counts[key] = self._counts.get(key, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            counters: dict[str, int] = {
                _format_key(name, labels): count for (name, labels), count in self._counters.items()
            }
            observations: dict[str, dict[str, float | int]] = {
                _format_key(name, labels): {
                    "count": self._counts[(name, labels)],
                    "sum": round(total, 4),
                }
                for (name, labels), total in self._sums.items()
            }
        return {
            "counters": counters,
            "observations": observations,
        }


def _format_key(name: str, labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return name
    label_str = ",".join(f"{k}={v}" for k, v in labels)
    return f"{name}{{{label_str}}}"


def get_default_ingestion_metrics() -> IngestionMetricsRegistry:
    return _DEFAULT_METRICS


_DEFAULT_METRICS = IngestionMetricsRegistry()
