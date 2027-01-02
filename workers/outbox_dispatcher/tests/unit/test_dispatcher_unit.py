"""Unit tests for Outbox Dispatcher settings, backoff math, allowlist, and isolation."""

import random
import sys

import pytest
from pydantic import SecretStr, ValidationError

from outbox_dispatcher.errors import InvalidErrorCodeError
from outbox_dispatcher.retry import (
    ALLOWED_OUTBOX_ERROR_CODES,
    compute_retry_delay_seconds,
    validate_error_code,
)
from outbox_dispatcher.settings import DispatcherSettings, redact_database_url


def test_dispatcher_settings_defaults_and_validation() -> None:
    defaults = DispatcherSettings(_env_file=None)
    assert defaults.outbox_batch_size == 50
    assert defaults.outbox_poll_interval_ms == 1000
    assert defaults.outbox_lease_duration_seconds == 60.0
    assert defaults.outbox_db_connect_timeout_seconds == 5
    assert defaults.outbox_db_statement_timeout_ms == 15_000
    assert defaults.outbox_retry_base_seconds == 5.0
    assert defaults.outbox_retry_max_seconds == 900.0
    assert defaults.outbox_retry_jitter_ratio == 0.20

    configured = DispatcherSettings(
        _env_file=None,
        OUTBOX_DATABASE_URL="postgresql+psycopg://disp:secret_pw@127.0.0.1:5432/ada",
    )
    assert isinstance(configured.outbox_database_url, SecretStr)
    assert "secret_pw" not in repr(configured.outbox_database_url)
    assert "secret_pw" not in redact_database_url(configured.outbox_database_url.get_secret_value())

    for bad_url in [
        "postgresql://u:p@127.0.0.1:5432/d",
        "postgresql+asyncpg://u:p@127.0.0.1:5432/d",
        "sqlite+aiosqlite:///test.db",
        "postgresql+psycopg:///no_host",
    ]:
        with pytest.raises(ValidationError):
            DispatcherSettings(_env_file=None, OUTBOX_DATABASE_URL=bad_url)

    # retry_max < retry_base rejected
    with pytest.raises(ValidationError, match="OUTBOX_RETRY_MAX_SECONDS"):
        DispatcherSettings(
            _env_file=None,
            OUTBOX_RETRY_BASE_SECONDS=60.0,
            OUTBOX_RETRY_MAX_SECONDS=30.0,
        )

    # lease_duration <= statement_timeout rejected
    with pytest.raises(ValidationError, match="OUTBOX_LEASE_DURATION_SECONDS"):
        DispatcherSettings(
            _env_file=None,
            OUTBOX_LEASE_DURATION_SECONDS=10.0,
            OUTBOX_DB_STATEMENT_TIMEOUT_MS=15_000,
        )

    # jitter out of range rejected
    with pytest.raises(ValidationError):
        DispatcherSettings(_env_file=None, OUTBOX_RETRY_JITTER_RATIO=0.9)


def test_retry_backoff_overflow_safe_and_bounded() -> None:
    rng = random.Random(42)
    assert (
        compute_retry_delay_seconds(1, base_seconds=5.0, max_seconds=900.0, jitter_ratio=0.0) == 5.0
    )
    assert (
        compute_retry_delay_seconds(2, base_seconds=5.0, max_seconds=900.0, jitter_ratio=0.0)
        == 10.0
    )
    assert (
        compute_retry_delay_seconds(4, base_seconds=5.0, max_seconds=900.0, jitter_ratio=0.0)
        == 40.0
    )
    # Caps cleanly without integer/float overflow even at attempt_count=10000
    assert (
        compute_retry_delay_seconds(10_000, base_seconds=5.0, max_seconds=900.0, jitter_ratio=0.0)
        == 900.0
    )
    for attempt in (1, 5, 20, 1000):
        delay = compute_retry_delay_seconds(
            attempt, base_seconds=5.0, max_seconds=900.0, jitter_ratio=0.20, rng=rng
        )
        assert 0.0 <= delay <= 900.0


def test_error_code_allowlist() -> None:
    for code in ALLOWED_OUTBOX_ERROR_CODES:
        assert validate_error_code(code) == code

    for bad_code in [
        "",
        "raw exception: password=123",
        "SELECT * FROM outbox_events",
        "redis://:secret@host/0",
        "ARBITRARY_CODE",
    ]:
        with pytest.raises(InvalidErrorCodeError):
            validate_error_code(bad_code)


def test_dispatcher_is_isolated_from_api_package() -> None:
    for forbidden in ("fastapi", "autonomous_data_analyst"):
        assert forbidden not in sys.modules


def test_transport_routing_envelope_and_redis_settings() -> None:
    import asyncio
    from datetime import UTC, datetime
    from unittest.mock import AsyncMock, MagicMock
    from uuid import uuid4

    from outbox_dispatcher.errors import UnsupportedEventTypeError
    from outbox_dispatcher.models import ClaimedOutboxEvent
    from outbox_dispatcher.publisher import PublishStatus, TaskiqRedisPublisher
    from outbox_dispatcher.routing import resolve_task_name
    from outbox_dispatcher.settings import redact_redis_url
    from outbox_dispatcher.transport import to_transport_envelope

    assert resolve_task_name("diagnostic.transport_probe", "1.0") == "platform.transport_probe"
    with pytest.raises(UnsupportedEventTypeError):
        resolve_task_name("dataset.delete", "1.0")
    with pytest.raises(UnsupportedEventTypeError):
        resolve_task_name("diagnostic.transport_probe", "9.9")

    assert (
        redact_redis_url("redis://:pw_secret@127.0.0.1:6379/0")
        == "redis://***:***@127.0.0.1:6379/0"
    )
    with pytest.raises(ValidationError, match="OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS"):
        DispatcherSettings(
            _env_file=None,
            OUTBOX_LEASE_DURATION_SECONDS=30.0,
            OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS=30.0,
        )

    evt = ClaimedOutboxEvent(
        id=uuid4(),
        event_type="diagnostic.transport_probe",
        schema_version="1.0",
        aggregate_type="diagnostic_probe",
        aggregate_id=uuid4(),
        payload={"ok": True},
        correlation_id="corr_u1",
        idempotency_key="idem_u1",
        created_at=datetime.now(UTC),
        attempt_count=1,
        max_attempts=20,
        lease_owner=str(uuid4()),
        lease_expires_at=datetime.now(UTC),
    )
    env = to_transport_envelope(evt)
    assert env.outbox_event_id == evt.id

    # Verify TimeoutError is classified as AMBIGUOUS_FAILURE (never silently marked published).
    fake_broker = MagicMock()
    fake_broker.kick = AsyncMock(side_effect=TimeoutError("network timeout"))
    settings = DispatcherSettings(
        _env_file=None,
        OUTBOX_REDIS_URL="redis://127.0.0.1:6379/0",
    )
    publisher = TaskiqRedisPublisher(settings, broker=fake_broker)
    outcome = asyncio.run(publisher.publish(evt))
    assert outcome.status is PublishStatus.AMBIGUOUS_FAILURE
    assert outcome.error_code == "PUBLISH_TIMEOUT"
