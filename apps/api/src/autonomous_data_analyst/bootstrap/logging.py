"""Structured JSON logging and request-scoped trace ID context management."""

import json
import logging
import sys
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from typing import Any

from autonomous_data_analyst.bootstrap.config import Settings

_trace_id_var: ContextVar[str | None] = ContextVar("trace_id", default=None)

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


def get_trace_id() -> str | None:
    """Return the active request trace ID for the current execution context."""
    return _trace_id_var.get()


def set_trace_id(trace_id: str) -> Token[str | None]:
    """Bind a validated trace ID to the current execution context."""
    return _trace_id_var.set(trace_id)


def reset_trace_id(token: Token[str | None]) -> None:
    """Restore the previous trace ID context to avoid cross-request leakage."""
    _trace_id_var.reset(token)


class JsonLogFormatter(logging.Formatter):
    """Format log records as single-line JSON suitable for centralized collection."""

    def __init__(self, *, app_name: str, environment: str) -> None:
        super().__init__()
        self._app_name = app_name
        self._environment = environment

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "trace_id": getattr(record, "trace_id", None) or get_trace_id(),
            "environment": self._environment,
            "app_name": self._app_name,
        }

        for key, value in record.__dict__.items():
            if key in _STANDARD_RECORD_ATTRS or key.startswith("_") or key in payload:
                continue
            payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_logging(settings: Settings) -> None:
    """Configure root stdlib logging to emit structured JSON records to stdout."""
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(
        JsonLogFormatter(app_name=settings.app_name, environment=settings.app_env.value)
    )

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(settings.log_level)

    for noisy_logger in ("uvicorn.access",):
        logging.getLogger(noisy_logger).handlers.clear()
        logging.getLogger(noisy_logger).propagate = False
