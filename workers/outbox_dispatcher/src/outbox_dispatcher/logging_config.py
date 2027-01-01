"""Structured JSON logging for the standalone Outbox Dispatcher."""

import json
import logging
import sys
from datetime import UTC, datetime

from outbox_dispatcher.settings import DispatcherSettings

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


class _DispatcherJsonFormatter(logging.Formatter):
    def __init__(self, environment: str, dispatcher_id: str) -> None:
        super().__init__()
        self._environment = environment
        self._dispatcher_id = dispatcher_id

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "environment": self._environment,
            "service": "outbox_dispatcher",
            "dispatcher_id": self._dispatcher_id,
        }
        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_ATTRS and not key.startswith("_"):
                payload[key] = value
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_dispatcher_logging(settings: DispatcherSettings) -> None:
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(
        _DispatcherJsonFormatter(
            environment=settings.outbox_env,
            dispatcher_id=settings.outbox_dispatcher_id,
        )
    )
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(settings.outbox_log_level)
