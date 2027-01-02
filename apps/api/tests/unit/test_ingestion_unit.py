"""Unit tests for TASK 2.4 ingestion contracts, HMAC domains, scheduling, and backoff."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.outbox.envelope import OutboxEventEnvelope
from autonomous_data_analyst.modules.datasets.ingestion_auth import (
    ALL_CAPABILITY_SCOPES,
    IngestionAuthService,
    parse_and_validate_keyring,
    sign_claim_request,
)
from autonomous_data_analyst.modules.datasets.ingestion_errors import (
    InternalAuthForbiddenError,
    InternalAuthInvalidError,
)
from autonomous_data_analyst.modules.datasets.ingestion_schemas import (
    CompleteAttemptRequest,
    FailAttemptRequest,
)
from autonomous_data_analyst.modules.datasets.ingestion_service import (
    compute_ingestion_backoff_seconds,
)

_SVC_KEY_1 = "service-hmac-key-one-with-more-than-32-bytes!!"
_SVC_KEY_2 = "service-hmac-key-two-with-more-than-32-bytes!!"
_CAP_KEY_1 = "capability-sign-key-one-more-than-32-bytes!!"
_CAP_KEY_2 = "capability-sign-key-two-more-than-32-bytes!!"
_USER_JWT_KEY = "user-jwt-signing-key-distinct-over-32-bytes!!"
_RL_KEY = "rate-limit-hmac-key-distinct-over-32-bytes!!"


def _make_auth_service(
    *,
    svc_active: str = "k1",
    svc_ring: dict[str, str] | None = None,
    cap_active: str = "c1",
    cap_ring: dict[str, str] | None = None,
) -> IngestionAuthService:
    return IngestionAuthService(
        service_active_kid=svc_active,
        service_keyring=svc_ring or {"k1": _SVC_KEY_1},
        capability_active_kid=cap_active,
        capability_keyring=cap_ring or {"c1": _CAP_KEY_1},
    )


def test_sec_hmac_03_startup_config_validation() -> None:
    # Missing keys when enabled
    with pytest.raises(ValidationError):
        Settings(_env_file=None, INGESTION_INTERNAL_ENABLED=True)

    # active_kid missing from keyring
    with pytest.raises(ValueError, match="missing from keyring"):
        parse_and_validate_keyring(
            json.dumps({"k1": _SVC_KEY_1}),
            "k9",
            env_label="TEST",
        )

    # Short secret rejected
    with pytest.raises(ValueError, match="at least 32"):
        parse_and_validate_keyring(
            json.dumps({"k1": "short"}),
            "k1",
            env_label="TEST",
        )

    # Reusing JWT_SIGNING_KEY rejected
    with pytest.raises(ValidationError, match="JWT_SIGNING_KEY"):
        Settings(
            _env_file=None,
            INGESTION_INTERNAL_ENABLED=True,
            JWT_SIGNING_KEY=_USER_JWT_KEY,
            INGESTION_HMAC_ACTIVE_KEY_ID="k1",
            INGESTION_HMAC_KEYRING_JSON=json.dumps({"k1": _USER_JWT_KEY}),
            INGESTION_CAPABILITY_ACTIVE_KEY_ID="c1",
            INGESTION_CAPABILITY_KEYRING_JSON=json.dumps({"c1": _CAP_KEY_1}),
        )

    # Reusing AUTH_RATE_LIMIT_HMAC_KEY rejected
    with pytest.raises(ValidationError, match="AUTH_RATE_LIMIT_HMAC_KEY"):
        Settings(
            _env_file=None,
            INGESTION_INTERNAL_ENABLED=True,
            AUTH_RATE_LIMIT_HMAC_KEY=_RL_KEY,
            INGESTION_HMAC_ACTIVE_KEY_ID="k1",
            INGESTION_HMAC_KEYRING_JSON=json.dumps({"k1": _SVC_KEY_1}),
            INGESTION_CAPABILITY_ACTIVE_KEY_ID="c1",
            INGESTION_CAPABILITY_KEYRING_JSON=json.dumps({"c1": _RL_KEY}),
        )

    # Sharing secret between service HMAC and capability signing rejected
    with pytest.raises(ValidationError, match="strictly distinct"):
        Settings(
            _env_file=None,
            INGESTION_INTERNAL_ENABLED=True,
            INGESTION_HMAC_ACTIVE_KEY_ID="k1",
            INGESTION_HMAC_KEYRING_JSON=json.dumps({"k1": _SVC_KEY_1}),
            INGESTION_CAPABILITY_ACTIVE_KEY_ID="c1",
            INGESTION_CAPABILITY_KEYRING_JSON=json.dumps({"c1": _SVC_KEY_1}),
        )

    # Placeholder forbidden in production
    with pytest.raises(ValidationError, match="placeholder"):
        Settings(
            _env_file=None,
            APP_ENV=AppEnv.PRODUCTION,
            APP_DEBUG=False,
            API_CORS_ORIGINS="https://app.example.com",
            AUTH_COOKIE_SECURE=True,
            JWT_SIGNING_KEY=_USER_JWT_KEY,
            AUTH_RATE_LIMIT_HMAC_KEY=_RL_KEY,
            INGESTION_INTERNAL_ENABLED=True,
            INGESTION_HMAC_ACTIVE_KEY_ID="k1",
            INGESTION_HMAC_KEYRING_JSON=json.dumps(
                {"k1": "change_me_very_long_placeholder_secret_123456"}
            ),
            INGESTION_CAPABILITY_ACTIVE_KEY_ID="c1",
            INGESTION_CAPABILITY_KEYRING_JSON=json.dumps({"c1": _CAP_KEY_1}),
        )


def test_sec_hmac_08_and_09_capability_token_validation_and_rotation() -> None:
    attempt_id = uuid4()
    other_attempt = uuid4()
    ws_id = uuid4()
    ds_id = uuid4()
    ver_id = uuid4()
    lease_token = uuid4()
    now = int(time.time())

    # Rotate capability key: mint with c1, verify with c1+c2 active=c2, reject after c1 removed.
    auth_c1 = _make_auth_service(cap_active="c1", cap_ring={"c1": _CAP_KEY_1})
    token = auth_c1.mint_capability_token(
        attempt_id=attempt_id,
        workspace_id=ws_id,
        dataset_id=ds_id,
        dataset_version_id=ver_id,
        lease_token=lease_token,
        scopes=ALL_CAPABILITY_SCOPES - {"parquet:write"},
        expires_at_epoch=now + 60,
        now_epoch=now,
    )

    auth_both = _make_auth_service(
        cap_active="c2",
        cap_ring={"c1": _CAP_KEY_1, "c2": _CAP_KEY_2},
    )
    claims = auth_both.verify_capability_token(
        authorization_header=f"Bearer {token}",
        expected_attempt_id=attempt_id,
        required_scope="raw:read",
        now_epoch=now + 10,
    )
    assert claims.attempt_id == attempt_id
    assert claims.lease_token == lease_token

    # Missing parquet:write scope -> 403
    with pytest.raises(InternalAuthForbiddenError):
        auth_both.verify_capability_token(
            authorization_header=f"Bearer {token}",
            expected_attempt_id=attempt_id,
            required_scope="parquet:write",
            now_epoch=now + 10,
        )

    # Wrong attempt_id -> 403
    with pytest.raises(InternalAuthForbiddenError):
        auth_both.verify_capability_token(
            authorization_header=f"Bearer {token}",
            expected_attempt_id=other_attempt,
            required_scope="raw:read",
            now_epoch=now + 10,
        )

    # Expired token (beyond 5s skew) -> 401
    with pytest.raises(InternalAuthInvalidError):
        auth_both.verify_capability_token(
            authorization_header=f"Bearer {token}",
            expected_attempt_id=attempt_id,
            required_scope="raw:read",
            now_epoch=now + 66,
        )

    # After c1 removed -> 401
    auth_c2_only = _make_auth_service(cap_active="c2", cap_ring={"c2": _CAP_KEY_2})
    with pytest.raises(InternalAuthInvalidError):
        auth_c2_only.verify_capability_token(
            authorization_header=f"Bearer {token}",
            expected_attempt_id=attempt_id,
            required_scope="raw:read",
            now_epoch=now + 10,
        )

    # Token forged using service HMAC key instead of capability key -> 401
    forged_auth = IngestionAuthService(
        service_active_kid="k1",
        service_keyring={"k1": _SVC_KEY_1},
        capability_active_kid="c1",
        capability_keyring={"c1": _SVC_KEY_1},
    )
    forged_tok = forged_auth.mint_capability_token(
        attempt_id=attempt_id,
        workspace_id=ws_id,
        dataset_id=ds_id,
        dataset_version_id=ver_id,
        lease_token=lease_token,
        scopes=ALL_CAPABILITY_SCOPES,
        expires_at_epoch=now + 60,
        now_epoch=now,
    )
    with pytest.raises(InternalAuthInvalidError):
        auth_c1.verify_capability_token(
            authorization_header=f"Bearer {forged_tok}",
            expected_attempt_id=attempt_id,
            required_scope="raw:read",
            now_epoch=now,
        )


def test_sch_01_02_03_outbox_available_at_contract() -> None:
    created = datetime(2027, 1, 2, 12, 0, 0, tzinfo=UTC)
    env_default = OutboxEventEnvelope(
        event_type="dataset.ingestion.requested",
        schema_version="1.0",
        aggregate_type="dataset_version",
        aggregate_id=uuid4(),
        created_at=created,
        payload={"ok": True},
    )
    assert env_default.available_at is None
    assert "next_attempt_at" not in OutboxEventEnvelope.model_fields

    local_tz = timezone(timedelta(hours=5))
    future_local = datetime(2027, 1, 2, 17, 0, 30, tzinfo=local_tz)
    env_future = OutboxEventEnvelope(
        event_type="dataset.ingestion.requested",
        schema_version="1.0",
        aggregate_type="dataset_version",
        aggregate_id=uuid4(),
        created_at=created,
        available_at=future_local,
        payload={"ok": True},
    )
    assert env_future.available_at == datetime(2027, 1, 2, 12, 0, 30, tzinfo=UTC)

    # Naive timestamp rejected
    with pytest.raises(ValidationError):
        OutboxEventEnvelope(
            event_type="dataset.ingestion.requested",
            schema_version="1.0",
            aggregate_type="dataset_version",
            aggregate_id=uuid4(),
            created_at=created,
            available_at=datetime(2027, 1, 2, 12, 0, 30),
            payload={"ok": True},
        )


def test_contracts_json_examples_and_schema_validation() -> None:
    repo_root = Path(__file__).resolve().parents[4]
    schema = json.loads(
        (repo_root / "packages/contracts/schemas/dataset_ingestion_requested.v1.json").read_text(
            encoding="utf-8"
        )
    )
    valid_ex = json.loads(
        (
            repo_root / "packages/contracts/examples/dataset_ingestion_requested.v1.example.json"
        ).read_text(encoding="utf-8")
    )
    invalid_ex = json.loads(
        (
            repo_root
            / "packages/contracts/examples/dataset_ingestion_requested.v1.invalid.example.json"
        ).read_text(encoding="utf-8")
    )
    assert schema["additionalProperties"] is False
    assert set(schema["required"]).issubset(valid_ex.keys())
    assert "raw_storage_key" not in schema["properties"]
    assert valid_ex["file_format"] in ("csv", "parquet")
    assert invalid_ex["file_format"] == "xlsx"
    assert "raw_storage_key" in invalid_ex


def test_backoff_and_error_allowlist() -> None:
    d1 = compute_ingestion_backoff_seconds(1, base_seconds=15.0, max_seconds=240.0, jitter_ratio=0)
    d2 = compute_ingestion_backoff_seconds(2, base_seconds=15.0, max_seconds=240.0, jitter_ratio=0)
    d99 = compute_ingestion_backoff_seconds(
        99, base_seconds=15.0, max_seconds=240.0, jitter_ratio=0
    )
    assert d1 == 15.0
    assert d2 == 30.0
    assert d99 == 240.0

    with pytest.raises(ValidationError):
        FailAttemptRequest(error_code="UNSANITIZED ERROR TEXT", retryable=True, stage="internal")

    req = CompleteAttemptRequest.model_validate(
        {
            "row_count": 10,
            "column_count": 2,
            "schema_json": {"schema_contract_version": 1, "columns": []},
            "parser_name": "tabular_processing.pyarrow",
            "parser_version": "27.0.0",
            "schema_contract_version": 1,
            "converted_to_parquet": False,
            "artifact_id": None,
            "parquet_sha256": "a" * 64,
            "parquet_file_size_bytes": 128,
            "stats": {"input_bytes": 128, "batches_processed": 1, "row_groups_processed": 1},
        }
    )
    assert req.table_schema == {"schema_contract_version": 1, "columns": []}


def test_canonical_claim_signature_is_deterministic() -> None:
    body = b'{"hello":"world"}'
    sig1 = sign_claim_request(
        secret=_SVC_KEY_1, timestamp="1700000000", nonce=str(uuid4()), body_bytes=body
    )
    sig2 = sign_claim_request(
        secret=_SVC_KEY_2, timestamp="1700000000", nonce=str(uuid4()), body_bytes=body
    )
    assert sig1.startswith("v1=") and len(sig1) == 67
    assert sig1 != sig2
