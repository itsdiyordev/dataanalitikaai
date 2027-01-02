"""Thin FastAPI router factory for Secure Dataset Upload API (TASK 2.2 remediation).

Endpoints:
- POST /api/v1/datasets/uploads                       (initial dataset + v1)
- POST /api/v1/datasets/{dataset_id}/versions/uploads (new immutable version)

Request-body protection uses FastAPI's native route-level ``max_body_size`` and
``form_limits`` (enforced by Starlette's ``RequestBodyLimitMiddleware`` and
``MultiPartParser`` *before* multipart spooling and endpoint execution), paired
with ``UploadAdmissionMiddleware`` for pre-parse global concurrency admission,
malformed/oversized ``Content-Length`` rejection, and uniform JSON 413 envelopes.
"""

import json
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import APIRouter, Depends, Form, Header, Request, Response, UploadFile, status
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.infrastructure.database.dependencies import get_db_session
from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.outbox.producer import OutboxProducer
from autonomous_data_analyst.infrastructure.redis.client import RedisManager
from autonomous_data_analyst.infrastructure.storage import get_storage_backend
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.errors import DatasetValidationError
from autonomous_data_analyst.modules.datasets.idempotency import UploadIdempotencyRepository
from autonomous_data_analyst.modules.datasets.repository import DatasetRepository
from autonomous_data_analyst.modules.datasets.schemas import DatasetCreateInput
from autonomous_data_analyst.modules.datasets.service import DatasetRegistryService
from autonomous_data_analyst.modules.datasets.upload_schemas import UploadEnvelope, UploadMeta
from autonomous_data_analyst.modules.datasets.upload_service import (
    DatasetUploadService,
    WorkspaceUploadConcurrencyGuard,
)
from autonomous_data_analyst.modules.identity.rate_limit import (
    RedisRateLimiter,
    resolve_rate_limit_hmac_key,
)
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext
from autonomous_data_analyst.modules.workspaces.dependencies import require_workspace_owner
from autonomous_data_analyst.ports.storage import StorageBackend

_MAX_TAGS_FORM_LENGTH = 2048


def _meta(request: Request) -> UploadMeta:
    trace_id = getattr(request.state, "trace_id", None) or get_trace_id()
    return UploadMeta(trace_id=trace_id, api_version="v1")


def get_upload_service(
    request: Request,
    storage: StorageBackend = Depends(get_storage_backend),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> DatasetUploadService:
    # Release any read transaction opened by auth/workspace dependencies before streaming bytes.
    del session
    settings: Settings = request.app.state.settings
    db_manager = getattr(request.app.state, "db_manager", None)
    if not isinstance(db_manager, DatabaseManager):
        raise RuntimeError("Database manager is not initialized.")
    redis_manager: object = getattr(request.app.state, "redis_manager", None)
    redis_client = redis_manager.client if isinstance(redis_manager, RedisManager) else None
    hmac_key = resolve_rate_limit_hmac_key(settings)
    rate_limiter = RedisRateLimiter(
        redis_client,
        hmac_key=hmac_key,
        fail_closed=settings.rate_limit_fail_closed,
    )
    concurrency_guard: WorkspaceUploadConcurrencyGuard = request.app.state.upload_concurrency_guard
    audit_service = getattr(request.app.state, "audit_service", None)
    dataset_repo = DatasetRepository()
    return DatasetUploadService(
        settings=settings,
        storage=storage,
        dataset_service=DatasetRegistryService(dataset_repo),
        dataset_repo=dataset_repo,
        idempotency_repo=UploadIdempotencyRepository(),
        session_factory=db_manager.session_factory,
        rate_limiter=rate_limiter,
        concurrency_guard=concurrency_guard,
        outbox_producer=OutboxProducer(),
        audit_service=audit_service if isinstance(audit_service, AuditService) else None,
    )


async def _iter_upload_chunks(upload_file: UploadFile, chunk_size: int) -> AsyncIterator[bytes]:
    try:
        while True:
            chunk = await upload_file.read(chunk_size)
            if not chunk:
                break
            yield chunk
    finally:
        await upload_file.close()


def _parse_tags_form(raw_tags: str | None) -> list[str]:
    if raw_tags is None or not raw_tags.strip():
        return []
    stripped = raw_tags.strip()
    if stripped.startswith("["):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise DatasetValidationError("tags must be a valid JSON array of strings.") from exc
        if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
            raise DatasetValidationError("tags must be a JSON array of strings.")
        return parsed
    return [item.strip() for item in stripped.split(",") if item.strip()]


def create_datasets_router(settings: Settings) -> APIRouter:
    """Build dataset upload router with runtime FastAPI ``max_body_size`` and ``form_limits``."""
    router = APIRouter(prefix="/datasets", tags=["dataset-uploads"])
    max_body_size = (
        settings.storage_max_object_size_bytes + settings.upload_multipart_overhead_bytes
    )
    max_field_size = settings.upload_max_field_size_bytes

    @router.post(
        "/uploads",
        response_model=UploadEnvelope,
        status_code=status.HTTP_201_CREATED,
        max_body_size=max_body_size,
        form_limits={
            "max_files": 1,
            "max_fields": 3,
            "max_part_size": max_field_size,
        },
    )
    async def upload_new_dataset(
        request: Request,
        response: Response,
        file: UploadFile,
        name: str = Form(..., min_length=1, max_length=200),
        description: str | None = Form(default=None, max_length=4000),
        tags: str | None = Form(default=None, max_length=_MAX_TAGS_FORM_LENGTH),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        workspace_context: WorkspaceContext = Depends(require_workspace_owner),  # noqa: B008
        session: AsyncSession = Depends(get_db_session),  # noqa: B008
        upload_service: DatasetUploadService = Depends(get_upload_service),  # noqa: B008
    ) -> UploadEnvelope:
        """Upload the initial CSV or Parquet file, creating a dataset and version 1."""
        if session.in_transaction():
            await session.rollback()
        try:
            dataset_input = DatasetCreateInput(
                name=name,
                description=description,
                tags=_parse_tags_form(tags),
            )
        except ValidationError as exc:
            raise DatasetValidationError("Invalid dataset metadata.") from exc

        outcome = await upload_service.upload_new_dataset(
            workspace_context=workspace_context,
            dataset_input=dataset_input,
            raw_filename=file.filename,
            raw_content_type=file.content_type,
            raw_idempotency_key=idempotency_key,
            chunks=_iter_upload_chunks(file, settings.storage_chunk_size_bytes),
        )
        if outcome.replayed:
            response.status_code = status.HTTP_200_OK
            response.headers["X-Idempotency-Replayed"] = "true"
        return UploadEnvelope(data=outcome.response, meta=_meta(request))

    @router.post(
        "/{dataset_id}/versions/uploads",
        response_model=UploadEnvelope,
        status_code=status.HTTP_201_CREATED,
        max_body_size=max_body_size,
        form_limits={
            "max_files": 1,
            "max_fields": 0,
            "max_part_size": max_field_size,
        },
    )
    async def upload_new_version(
        dataset_id: UUID,
        request: Request,
        response: Response,
        file: UploadFile,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        workspace_context: WorkspaceContext = Depends(require_workspace_owner),  # noqa: B008
        session: AsyncSession = Depends(get_db_session),  # noqa: B008
        upload_service: DatasetUploadService = Depends(get_upload_service),  # noqa: B008
    ) -> UploadEnvelope:
        """Upload a new immutable CSV or Parquet version to an existing dataset."""
        if session.in_transaction():
            await session.rollback()
        outcome = await upload_service.upload_new_version(
            workspace_context=workspace_context,
            dataset_id=dataset_id,
            raw_filename=file.filename,
            raw_content_type=file.content_type,
            raw_idempotency_key=idempotency_key,
            chunks=_iter_upload_chunks(file, settings.storage_chunk_size_bytes),
        )
        if outcome.replayed:
            response.status_code = status.HTTP_200_OK
            response.headers["X-Idempotency-Replayed"] = "true"
        return UploadEnvelope(data=outcome.response, meta=_meta(request))

    return router
