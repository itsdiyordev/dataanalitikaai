"""FastAPI application factory."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from autonomous_data_analyst import __version__
from autonomous_data_analyst.bootstrap.config import Settings, get_settings
from autonomous_data_analyst.bootstrap.error_handlers import register_exception_handlers
from autonomous_data_analyst.bootstrap.health import router as health_router
from autonomous_data_analyst.bootstrap.logging import configure_logging
from autonomous_data_analyst.bootstrap.middleware import RequestContextMiddleware
from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.redis.client import RedisManager
from autonomous_data_analyst.infrastructure.storage import create_storage_backend
from autonomous_data_analyst.modules.audit.repository import AuditRepository
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.router import create_datasets_router
from autonomous_data_analyst.modules.datasets.upload_middleware import (
    GlobalUploadAdmissionGuard,
    UploadAdmissionMiddleware,
)
from autonomous_data_analyst.modules.datasets.upload_service import WorkspaceUploadConcurrencyGuard
from autonomous_data_analyst.modules.identity import router as auth_router
from autonomous_data_analyst.modules.identity.passwords import Argon2idPasswordHasher
from autonomous_data_analyst.modules.identity.tokens import JWTService
from autonomous_data_analyst.modules.workspaces.repository import WorkspaceRepository
from autonomous_data_analyst.modules.workspaces.router import router as workspaces_router
from autonomous_data_analyst.modules.workspaces.service import WorkspaceProvisioningService

API_V1_PREFIX = "/api/v1"

logger = logging.getLogger("autonomous_data_analyst.lifecycle")


def register_api_routers(app: FastAPI, settings: Settings) -> None:
    """Register versioned API routers.

    Domain module routers (datasets, analyses, artifacts, audit, settings) will
    be attached here in subsequent implementation tasks.
    """
    api_v1_router = APIRouter(prefix=API_V1_PREFIX)
    api_v1_router.include_router(auth_router)
    api_v1_router.include_router(workspaces_router)
    api_v1_router.include_router(create_datasets_router(settings))
    app.include_router(api_v1_router)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure a FastAPI application instance."""
    resolved_settings = settings or get_settings()
    configure_logging(resolved_settings)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        db_manager: DatabaseManager | None = None
        redis_manager: RedisManager | None = None
        if resolved_settings.database_url is not None:
            db_manager = DatabaseManager.from_settings(resolved_settings)
        if resolved_settings.redis_url is not None:
            redis_manager = RedisManager.from_settings(resolved_settings)
        application.state.db_manager = db_manager
        application.state.redis_manager = redis_manager
        application.state.is_ready = True
        logger.info(
            "API application started",
            extra={
                "event": "app_startup",
                "environment": resolved_settings.app_env.value,
                "version": __version__,
                "docs_enabled": resolved_settings.docs_enabled,
                "database_configured": db_manager is not None,
                "redis_configured": redis_manager is not None,
            },
        )
        try:
            yield
        finally:
            application.state.is_ready = False
            if redis_manager is not None:
                await redis_manager.close()
                application.state.redis_manager = None
            if db_manager is not None:
                await db_manager.dispose()
                application.state.db_manager = None
            logger.info(
                "API application stopped",
                extra={"event": "app_shutdown", "environment": resolved_settings.app_env.value},
            )

    docs_url = "/docs" if resolved_settings.docs_enabled else None
    redoc_url = "/redoc" if resolved_settings.docs_enabled else None
    openapi_url = "/openapi.json" if resolved_settings.docs_enabled else None

    app = FastAPI(
        title=resolved_settings.app_name,
        version=__version__,
        debug=resolved_settings.app_debug,
        docs_url=docs_url,
        redoc_url=redoc_url,
        openapi_url=openapi_url,
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.is_ready = False
    app.state.db_manager = None
    app.state.redis_manager = None
    app.state.storage_backend = create_storage_backend(resolved_settings)
    app.state.password_hasher = Argon2idPasswordHasher.from_settings(resolved_settings)
    app.state.jwt_service = (
        JWTService.from_settings(resolved_settings)
        if resolved_settings.jwt_signing_key is not None
        else None
    )
    app.state.workspace_provisioner = WorkspaceProvisioningService(WorkspaceRepository())
    app.state.audit_service = AuditService(AuditRepository())
    app.state.upload_concurrency_guard = WorkspaceUploadConcurrencyGuard(
        resolved_settings.upload_max_concurrent_per_workspace
    )
    global_admission_guard = GlobalUploadAdmissionGuard(
        resolved_settings.upload_max_global_concurrent
    )
    app.state.global_upload_admission_guard = global_admission_guard

    # Middleware runs in reverse order of registration: RequestContextMiddleware
    # is added last so it wraps CORS, UploadAdmissionMiddleware, and every route
    # with a trace ID and timing.
    max_upload_body_size = (
        resolved_settings.storage_max_object_size_bytes
        + resolved_settings.upload_multipart_overhead_bytes
    )
    app.add_middleware(
        UploadAdmissionMiddleware,
        admission_guard=global_admission_guard,
        max_body_size=max_upload_body_size,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=resolved_settings.api_cors_origins,
        allow_credentials=resolved_settings.api_cors_allow_credentials,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=[
            "Authorization",
            "Content-Type",
            "Idempotency-Key",
            resolved_settings.auth_csrf_header_name,
            resolved_settings.trace_id_header,
        ],
        expose_headers=[resolved_settings.trace_id_header],
    )
    app.add_middleware(
        RequestContextMiddleware,
        trace_id_header=resolved_settings.trace_id_header,
        trace_id_max_length=resolved_settings.trace_id_max_length,
    )

    register_exception_handlers(app)
    app.include_router(health_router)
    register_api_routers(app, resolved_settings)

    return app
