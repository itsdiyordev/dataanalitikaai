"""Minimal structured JSON logging configuration for the Taskiq worker."""

import json
import logging
import sys
from datetime import UTC, datetime

from taskiq_worker.settings import WorkerSettings

_STANDARD_RECORD_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
        "taskName",
    }
)


class _WorkerJsonFormatter(logging.Formatter):
    """Render worker log records as single-line JSON without leaking secrets."""

    def __init__(self, environment: str) -> None:
        super().__init__()
        self._environment = environment

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "environment": self._environment,
            "service": "taskiq_worker",
        }
        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_ATTRS and not key.startswith("_"):
                payload[key] = value
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_worker_logging(settings: WorkerSettings) -> None:
    """Configure root JSON logging for the standalone Taskiq worker process."""
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(_WorkerJsonFormatter(environment=settings.worker_env))

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(settings.worker_log_level)
