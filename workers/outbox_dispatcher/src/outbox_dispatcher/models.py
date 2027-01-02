"""Typed immutable models returned by the Outbox claiming, leasing, and retry repository."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID


@dataclass(frozen=True, slots=True)
class ClaimedOutboxEvent:
    """Read-only snapshot of a claimed ``outbox_events`` row needed by publishers."""

    id: UUID
    event_type: str
    schema_version: str
    aggregate_type: str
    aggregate_id: UUID
    payload: dict[str, Any]
    correlation_id: str | None
    idempotency_key: str | None
    created_at: datetime
    attempt_count: int
    max_attempts: int
    lease_owner: str
    lease_expires_at: datetime


@dataclass(frozen=True, slots=True)
class RetryReleaseResult:
    """Summary returned after a fenced ``release_for_retry`` update succeeds."""

    event_id: UUID
    attempt_count: int
    next_attempt_at: datetime
    last_error_code: str
    last_error_at: datetime


@dataclass(frozen=True, slots=True)
class PublishCompletionResult:
    """Summary returned after a fenced ``mark_published`` update succeeds.

    ``published_at`` confirms acceptance by the Redis transport ONLY — it does
    NOT mean a Taskiq Worker has completed execution.
    """

    event_id: UUID
    published_at: datetime


@dataclass(frozen=True, slots=True)
class DeadLetterResult:
    """Summary returned after a fenced ``mark_dead_letter`` transition succeeds."""

    event_id: UUID
    attempt_count: int
    dead_lettered_at: datetime
    last_error_code: str
    last_error_at: datetime
