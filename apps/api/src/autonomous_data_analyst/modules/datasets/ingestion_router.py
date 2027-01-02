"""Thin FastAPI router for the Scoped Internal Ingestion API (TASK 2.4).

Base path: ``/internal/v1/ingestion``
- NOT exposed through public CORS / ingress.
- NEVER accepts user JWTs.
- ``POST /attempts/claim`` requires Service HMAC + fail-closed Redis nonce check.
- All ``/attempts/{attempt_id}/*`` require API-signed Bearer capability tokens.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from pydantic import ValidationError

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.redis.client import RedisManager
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.ingestion_auth import (
    CLAIM_REQUEST_PATH,
    IngestionAuthService,
)
from autonomous_data_analyst.modules.datasets.ingestion_errors import (
    IntegrityMismatchError,
    InternalAuthInvalidError,
    ProcessingOutputTooLargeError,
)
from autonomous_data_analyst.modules.datasets.ingestion_metrics import (
    get_default_ingestion_metrics,
)
from autonomous_data_analyst.modules.datasets.ingestion_schemas import (
    ClaimAttemptAlreadyTerminalResponse,
    ClaimAttemptClaimedResponse,
    ClaimAttemptRequest,
    ClaimAttemptStaleGenerationResponse,
    CompleteAttemptRequest,
    CompleteAttemptResponse,
    FailAttemptRequest,
    FailAttemptResponse,
    HeartbeatRequest,
    HeartbeatResponse,
    ParquetUploadResponse,
    StatusUpdateRequest,
    StatusUpdateResponse,
)
from autonomous_data_analyst.modules.datasets.ingestion_service import DatasetIngestionService
from autonomous_data_analyst.ports.storage import StorageBackend

INTERNAL_INGESTION_PREFIX = "/internal/v1/ingestion"

_MAX_CLAIM_BODY_BYTES = 4 * 1024
_MAX_HEARTBEAT_BODY_BYTES = 1024
_MAX_STATUS_BODY_BYTES = 1024
_MAX_COMPLETE_BODY_BYTES = 1024 * 1024
_MAX_FAIL_BODY_BYTES = 2 * 1024
_SHA256_HEADER_RE = re.compile(r"^[0-9a-f]{64}$")


def _get_auth_and_service(request: Request) -> tuple[IngestionAuthService, DatasetIngestionService]:
    settings: Settings = request.app.state.settings
    auth_service: IngestionAuthService | None = getattr(
        request.app.state, "ingestion_auth_service", None
    )
    if not settings.ingestion_internal_enabled or auth_service is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Internal ingestion API is disabled.",
        )
    db_manager = getattr(request.app.state, "db_manager", None)
    if not isinstance(db_manager, DatabaseManager):
        raise RuntimeError("Database manager is not initialized.")
    storage: StorageBackend = request.app.state.storage_backend
    audit_service = getattr(request.app.state, "audit_service", None)
    service = DatasetIngestionService(
        settings=settings,
        session_factory=db_manager.session_factory,
        storage=storage,
        auth_service=auth_service,
        audit_service=audit_service if isinstance(audit_service, AuditService) else None,
        metrics=get_default_ingestion_metrics(),
    )
    return auth_service, service


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > max_bytes:
                raise HTTPException(
                    status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                    detail="Request body exceeds allowed limit.",
                )
        except ValueError:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid Content-Length header.",
            ) from None
    buf = bytearray()
    async for chunk in request.stream():
        buf.extend(chunk)
        if len(buf) > max_bytes:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail="Request body exceeds allowed limit.",
            )
    return bytes(buf)


def create_internal_ingestion_router() -> APIRouter:
    """Build `/internal/v1/ingestion` router with strict auth and body limits."""
    router = APIRouter(prefix=INTERNAL_INGESTION_PREFIX, tags=["internal-ingestion"])

    @router.post(
        "/attempts/claim",
        response_model=(
            ClaimAttemptClaimedResponse
            | ClaimAttemptAlreadyTerminalResponse
            | ClaimAttemptStaleGenerationResponse
        ),
    )
    async def claim_attempt(
        request: Request,
        x_internal_key_id: str | None = Header(default=None, alias="X-Internal-Key-Id"),
        x_internal_timestamp: str | None = Header(default=None, alias="X-Internal-Timestamp"),
        x_internal_nonce: str | None = Header(default=None, alias="X-Internal-Nonce"),
        x_internal_signature: str | None = Header(default=None, alias="X-Internal-Signature"),
        x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    ) -> (
        ClaimAttemptClaimedResponse
        | ClaimAttemptAlreadyTerminalResponse
        | ClaimAttemptStaleGenerationResponse
    ):
        auth_service, service = _get_auth_and_service(request)
        raw_body = await _read_bounded_body(request, _MAX_CLAIM_BODY_BYTES)
        redis_manager: object = getattr(request.app.state, "redis_manager", None)
        redis_client = redis_manager.client if isinstance(redis_manager, RedisManager) else None
        kid = await auth_service.verify_claim_request(
            kid=x_internal_key_id,
            timestamp_raw=x_internal_timestamp,
            nonce=x_internal_nonce,
            signature_header=x_internal_signature,
            body_bytes=raw_body,
            redis_client=redis_client,
            path=CLAIM_REQUEST_PATH,
        )
        get_default_ingestion_metrics().inc("internal_auth_claims_total", kid=kid)
        try:
            payload = ClaimAttemptRequest.model_validate_json(raw_body)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Invalid claim request payload.",
            ) from exc
        corr = x_correlation_id or get_trace_id()
        return await service.claim_attempt(payload, correlation_id=corr)

    @router.post("/attempts/{attempt_id}/heartbeat", response_model=HeartbeatResponse)
    async def heartbeat(
        attempt_id: UUID,
        request: Request,
        authorization: str | None = Header(default=None, alias="Authorization"),
    ) -> HeartbeatResponse:
        auth_service, service = _get_auth_and_service(request)
        claims = auth_service.verify_capability_token(
            authorization_header=authorization,
            expected_attempt_id=attempt_id,
            required_scope="heartbeat",
        )
        raw_body = await _read_bounded_body(request, _MAX_HEARTBEAT_BODY_BYTES)
        try:
            HeartbeatRequest.model_validate_json(raw_body)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Invalid heartbeat payload.",
            ) from exc
        return await service.heartbeat(claims)

    @router.get("/attempts/{attempt_id}/raw")
    async def download_raw(
        attempt_id: UUID,
        request: Request,
        authorization: str | None = Header(default=None, alias="Authorization"),
    ) -> StreamingResponse:
        auth_service, service = _get_auth_and_service(request)
        claims = auth_service.verify_capability_token(
            authorization_header=authorization,
            expected_attempt_id=attempt_id,
            required_scope="raw:read",
        )
        handle = await service.resolve_raw_stream(claims)
        return StreamingResponse(
            service.iter_raw_bytes(handle),
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(handle.file_size_bytes),
                "X-Content-SHA256": handle.expected_sha256,
                "Cache-Control": "no-store",
            },
        )

    @router.post("/attempts/{attempt_id}/status", response_model=StatusUpdateResponse)
    async def update_status(
        attempt_id: UUID,
        request: Request,
        authorization: str | None = Header(default=None, alias="Authorization"),
        x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    ) -> StatusUpdateResponse:
        auth_service, service = _get_auth_and_service(request)
        claims = auth_service.verify_capability_token(
            authorization_header=authorization,
            expected_attempt_id=attempt_id,
            required_scope="status:write",
        )
        raw_body = await _read_bounded_body(request, _MAX_STATUS_BODY_BYTES)
        try:
            payload = StatusUpdateRequest.model_validate_json(raw_body)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Invalid status update payload.",
            ) from exc
        return await service.update_status(
            claims,
            target_status=payload.target_status,
            correlation_id=x_correlation_id or get_trace_id(),
        )

    @router.put("/attempts/{attempt_id}/parquet", response_model=ParquetUploadResponse)
    async def upload_parquet(
        attempt_id: UUID,
        request: Request,
        authorization: str | None = Header(default=None, alias="Authorization"),
        content_length: str | None = Header(default=None, alias="Content-Length"),
        x_content_sha256: str | None = Header(default=None, alias="X-Content-SHA256"),
        x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    ) -> ParquetUploadResponse:
        auth_service, service = _get_auth_and_service(request)
        claims = auth_service.verify_capability_token(
            authorization_header=authorization,
            expected_attempt_id=attempt_id,
            required_scope="parquet:write",
        )
        if content_length is None or x_content_sha256 is None:
            raise IntegrityMismatchError("Content-Length and X-Content-SHA256 are required.")
        try:
            declared_size = int(content_length)
        except ValueError:
            raise IntegrityMismatchError("Invalid Content-Length header.") from None
        sha_clean = x_content_sha256.strip().lower()
        if not _SHA256_HEADER_RE.fullmatch(sha_clean):
            raise IntegrityMismatchError("X-Content-SHA256 must be 64-char lowercase hex.")

        settings: Settings = request.app.state.settings
        if declared_size > settings.ingestion_max_parquet_output_bytes:
            raise ProcessingOutputTooLargeError()

        async def _stream() -> AsyncIterator[bytes]:
            async for chunk in request.stream():
                yield chunk

        return await service.stage_parquet_artifact(
            claims,
            expected_sha256=sha_clean,
            declared_size=declared_size,
            chunks=_stream(),
            correlation_id=x_correlation_id or get_trace_id(),
        )

    @router.post("/attempts/{attempt_id}/complete", response_model=CompleteAttemptResponse)
    async def complete_attempt(
        attempt_id: UUID,
        request: Request,
        authorization: str | None = Header(default=None, alias="Authorization"),
        x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    ) -> CompleteAttemptResponse:
        auth_service, service = _get_auth_and_service(request)
        claims = auth_service.verify_capability_token(
            authorization_header=authorization,
            expected_attempt_id=attempt_id,
            required_scope="complete",
        )
        raw_body = await _read_bounded_body(request, _MAX_COMPLETE_BODY_BYTES)
        try:
            payload = CompleteAttemptRequest.model_validate_json(raw_body)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Invalid completion payload.",
            ) from exc
        return await service.complete_attempt(
            claims,
            payload,
            correlation_id=x_correlation_id or get_trace_id(),
        )

    @router.post("/attempts/{attempt_id}/fail", response_model=FailAttemptResponse)
    async def fail_attempt(
        attempt_id: UUID,
        request: Request,
        authorization: str | None = Header(default=None, alias="Authorization"),
        x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
    ) -> FailAttemptResponse:
        auth_service, service = _get_auth_and_service(request)
        claims = auth_service.verify_capability_token(
            authorization_header=authorization,
            expected_attempt_id=attempt_id,
            required_scope="fail",
        )
        raw_body = await _read_bounded_body(request, _MAX_FAIL_BODY_BYTES)
        try:
            payload = FailAttemptRequest.model_validate_json(raw_body)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Invalid failure payload.",
            ) from exc
        return await service.fail_attempt(
            claims,
            payload,
            correlation_id=x_correlation_id or get_trace_id(),
        )

    return router


__all__ = [
    "INTERNAL_INGESTION_PREFIX",
    "InternalAuthInvalidError",
    "create_internal_ingestion_router",
]
