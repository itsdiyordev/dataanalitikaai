"""Unit tests for Audit schemas, canonical hashing, and privacy validation (TASK 1.10)."""

from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.modules.audit.hashing import (
    GENESIS_HASH,
    HASH_VERSION,
    compute_entry_hash,
    derive_advisory_lock_key,
    derive_chain_scope_key,
    format_timestamp_utc,
)
from autonomous_data_analyst.modules.audit.schemas import (
    AuditAction,
    AuditEventInput,
    AuditStatus,
)


def test_canonical_hash_is_deterministic_across_key_order_and_tz() -> None:
    event_id = uuid4()
    actor_id = uuid4()
    ws_id = uuid4()
    ts_utc = datetime(2027, 1, 2, 10, 15, 30, 123456, tzinfo=UTC)
    ts_plus5 = ts_utc.astimezone(timezone(timedelta(hours=5)))

    assert format_timestamp_utc(ts_utc) == format_timestamp_utc(ts_plus5)
    assert format_timestamp_utc(ts_utc) == "2027-01-02T10:15:30.123456Z"

    h1 = compute_entry_hash(
        hash_version=HASH_VERSION,
        chain_scope_key=derive_chain_scope_key(ws_id),
        chain_position=1,
        prev_hash=GENESIS_HASH,
        event_id=event_id,
        actor_user_id=actor_id,
        workspace_id=ws_id,
        timestamp=ts_utc,
        action_type=AuditAction.WORKSPACE_ACCESS_DENIED.value,
        resource_type="workspace",
        resource_id=str(ws_id),
        status=AuditStatus.BLOCKED.value,
        trace_id="trace-1",
        metadata={"b": 2, "a": "x"},
    )
    h2 = compute_entry_hash(
        hash_version=HASH_VERSION,
        chain_scope_key=derive_chain_scope_key(ws_id),
        chain_position=1,
        prev_hash=GENESIS_HASH,
        event_id=event_id,
        actor_user_id=actor_id,
        workspace_id=ws_id,
        timestamp=ts_plus5,
        action_type=AuditAction.WORKSPACE_ACCESS_DENIED.value,
        resource_type="workspace",
        resource_id=str(ws_id),
        status=AuditStatus.BLOCKED.value,
        trace_id="trace-1",
        metadata={"a": "x", "b": 2},
    )
    assert len(h1) == 64
    assert h1 == h2


def test_hash_changes_when_any_immutable_field_changes() -> None:
    base = {
        "hash_version": HASH_VERSION,
        "chain_scope_key": "global",
        "chain_position": 1,
        "prev_hash": GENESIS_HASH,
        "event_id": uuid4(),
        "actor_user_id": None,
        "workspace_id": None,
        "timestamp": datetime(2027, 1, 2, 10, 0, 0, tzinfo=UTC),
        "action_type": AuditAction.AUTH_LOGIN_FAILED.value,
        "resource_type": "auth_attempt",
        "resource_id": None,
        "status": AuditStatus.FAILED.value,
        "trace_id": "t-1",
        "metadata": {"reason": "invalid_credentials"},
    }
    expected = compute_entry_hash(**base)  # type: ignore[arg-type]
    assert compute_entry_hash(**{**base, "chain_position": 2}) != expected  # type: ignore[arg-type]
    assert compute_entry_hash(**{**base, "status": "blocked"}) != expected  # type: ignore[arg-type]
    assert compute_entry_hash(**{**base, "trace_id": "t-2"}) != expected  # type: ignore[arg-type]
    assert (
        compute_entry_hash(**{**base, "metadata": {"reason": "account_disabled"}}) != expected  # type: ignore[arg-type]
    )


def test_chain_scope_and_advisory_lock_key_are_deterministic() -> None:
    ws_id = uuid4()
    assert derive_chain_scope_key(None) == "global"
    assert derive_chain_scope_key(ws_id) == f"workspace:{ws_id}"
    k1 = derive_advisory_lock_key("global")
    k2 = derive_advisory_lock_key(derive_chain_scope_key(ws_id))
    assert k1 == derive_advisory_lock_key("global")
    assert -(2**63) <= k1 <= 2**63 - 1
    assert -(2**63) <= k2 <= 2**63 - 1
    assert k1 != k2


@pytest.mark.parametrize(
    "bad_metadata",
    [
        {"password": "secret"},
        {"raw_email": "alice"},
        {"jwt_token": "abc"},
        {"cookie": "sid"},
        {"client_ip": "127.0.0.1"},
        {"nested": {"a": 1}},
        {"items": [1, 2]},
        {"reason": "user@example.com"},
        {"reason": "10.0.0.1"},
        {"reason": "aaaaaaaaaa.bbbbbbbbbb.cccccccccc"},
        {"reason": "x" * 129},
        {f"k{i}": "v" for i in range(17)},
    ],
)
def test_audit_event_input_rejects_sensitive_and_malformed_metadata(
    bad_metadata: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        AuditEventInput(
            action_type=AuditAction.AUTH_LOGIN_FAILED.value,
            resource_type="auth_attempt",
            status=AuditStatus.FAILED,
            metadata=bad_metadata,  # type: ignore[arg-type]
        )


def test_audit_event_input_forbids_unknown_fields_and_bad_status() -> None:
    with pytest.raises(ValidationError):
        AuditEventInput(
            action_type=AuditAction.AUTH_LOGIN_FAILED.value,
            resource_type="auth_attempt",
            status="success",  # type: ignore[arg-type]
        )
    with pytest.raises(ValidationError):
        AuditEventInput(
            action_type=AuditAction.AUTH_LOGIN_FAILED.value,
            resource_type="auth_attempt",
            status=AuditStatus.FAILED,
            unexpected="boom",  # type: ignore[call-arg]
        )
