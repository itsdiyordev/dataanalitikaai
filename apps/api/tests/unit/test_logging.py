"""Unit tests for structured JSON logging and trace ID ContextVar isolation."""

import json
import logging

from autonomous_data_analyst.bootstrap.logging import (
    JsonLogFormatter,
    get_trace_id,
    reset_trace_id,
    set_trace_id,
)


def test_json_log_formatter_includes_required_fields_and_trace_id() -> None:
    formatter = JsonLogFormatter(
        app_name="Autonomous AI Data Analyst Platform",
        environment="test",
    )
    token = set_trace_id("req_test_12345")
    try:
        record = logging.LogRecord(
            name="autonomous_data_analyst.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=10,
            msg="Foundation check",
            args=(),
            exc_info=None,
        )
        record.event = "foundation_check"
        raw = formatter.format(record)
    finally:
        reset_trace_id(token)

    parsed = json.loads(raw)
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "autonomous_data_analyst.test"
    assert parsed["message"] == "Foundation check"
    assert parsed["trace_id"] == "req_test_12345"
    assert parsed["environment"] == "test"
    assert parsed["app_name"] == "Autonomous AI Data Analyst Platform"
    assert parsed["event"] == "foundation_check"
    assert "timestamp" in parsed
    assert get_trace_id() is None
