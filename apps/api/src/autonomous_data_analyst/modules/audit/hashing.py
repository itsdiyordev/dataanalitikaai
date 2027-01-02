"""Canonical serialization and SHA-256 hash-chain primitives for audit events."""

import hashlib
import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

HASH_VERSION = "sha256-v1"
GENESIS_HASH = "0" * 64
GLOBAL_CHAIN_SCOPE_KEY = "global"


def derive_chain_scope_key(workspace_id: UUID | None) -> str:
    """Return deterministic chain scope identifier for a workspace or global event."""
    if workspace_id is None:
        return GLOBAL_CHAIN_SCOPE_KEY
    return f"workspace:{workspace_id}"


def derive_advisory_lock_key(chain_scope_key: str) -> int:
    """Derive a deterministic signed 64-bit key for ``pg_advisory_xact_lock``."""
    digest = hashlib.sha256(f"ada:audit:chain:{chain_scope_key}".encode()).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def normalize_timestamp_utc(value: datetime) -> datetime:
    """Return a timezone-aware UTC datetime at microsecond precision."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Audit event timestamp must be timezone-aware.")
    return value.astimezone(UTC)


def format_timestamp_utc(value: datetime) -> str:
    """Format a UTC datetime stably as ``YYYY-MM-DDTHH:MM:SS.ffffffZ``."""
    utc_value = normalize_timestamp_utc(value)
    return utc_value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def serialize_metadata_canonical(metadata: dict[str, Any]) -> str:
    """Serialize metadata deterministically as compact UTF-8 JSON with sorted keys."""
    return json.dumps(
        metadata,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def canonicalize_audit_payload(
    *,
    hash_version: str,
    chain_scope_key: str,
    chain_position: int,
    prev_hash: str,
    event_id: UUID,
    actor_user_id: UUID | None,
    workspace_id: UUID | None,
    timestamp: datetime,
    action_type: str,
    resource_type: str,
    resource_id: str | None,
    status: str,
    trace_id: str | None,
    metadata: dict[str, Any],
) -> bytes:
    """Build deterministic UTF-8 canonical JSON bytes covering all immutable fields."""
    payload: dict[str, Any] = {
        "action_type": action_type,
        "actor_user_id": str(actor_user_id) if actor_user_id is not None else None,
        "chain_position": chain_position,
        "chain_scope_key": chain_scope_key,
        "event_id": str(event_id),
        "hash_version": hash_version,
        "metadata": metadata,
        "prev_hash": prev_hash,
        "resource_id": resource_id,
        "resource_type": resource_type,
        "status": status,
        "timestamp": format_timestamp_utc(timestamp),
        "trace_id": trace_id,
        "workspace_id": str(workspace_id) if workspace_id is not None else None,
    }
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def compute_entry_hash(
    *,
    hash_version: str = HASH_VERSION,
    chain_scope_key: str,
    chain_position: int,
    prev_hash: str,
    event_id: UUID,
    actor_user_id: UUID | None,
    workspace_id: UUID | None,
    timestamp: datetime,
    action_type: str,
    resource_type: str,
    resource_id: str | None,
    status: str,
    trace_id: str | None,
    metadata: dict[str, Any],
) -> str:
    """Compute SHA-256 hex digest over canonical serialized audit event bytes."""
    canonical = canonicalize_audit_payload(
        hash_version=hash_version,
        chain_scope_key=chain_scope_key,
        chain_position=chain_position,
        prev_hash=prev_hash,
        event_id=event_id,
        actor_user_id=actor_user_id,
        workspace_id=workspace_id,
        timestamp=timestamp,
        action_type=action_type,
        resource_type=resource_type,
        resource_id=resource_id,
        status=status,
        trace_id=trace_id,
        metadata=metadata,
    )
    return hashlib.sha256(canonical).hexdigest()
