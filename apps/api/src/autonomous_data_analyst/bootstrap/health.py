"""Infrastructure liveness and readiness endpoints."""

from typing import Literal

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from autonomous_data_analyst import __version__
from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.database.health import check_database_health
from autonomous_data_analyst.infrastructure.redis.client import RedisManager
from autonomous_data_analyst.infrastructure.redis.health import check_redis_health

router = APIRouter(prefix="/health", tags=["Health"])


class HealthCheckResponse(BaseModel):
    """Stable health check response schema."""

    status: Literal["ok", "unavailable"]
    check: Literal["live", "ready"]
    version: str
    checks: dict[str, Literal["ok", "unavailable", "not_configured"]] = Field(default_factory=dict)


@router.get("/live", response_model=HealthCheckResponse, summary="Liveness probe")
async def liveness() -> HealthCheckResponse:
    """Confirm that the API process is running (independent of database availability)."""
    return HealthCheckResponse(
        status="ok",
        check="live",
        version=__version__,
        checks={"application": "ok"},
    )


@router.get("/ready", response_model=HealthCheckResponse, summary="Readiness probe")
async def readiness(request: Request) -> JSONResponse:
    """Verify application initialization, PostgreSQL (``SELECT 1``), and Redis (``PING``).

    Returns ``200`` only when all required infrastructure dependencies are ``ok``.
    """
    app_ready = bool(getattr(request.app.state, "is_ready", False))
    raw_db: object = getattr(request.app.state, "db_manager", None)
    raw_redis: object = getattr(request.app.state, "redis_manager", None)
    raw_settings: object = getattr(request.app.state, "settings", None)

    db_manager = raw_db if isinstance(raw_db, DatabaseManager) else None
    redis_manager = raw_redis if isinstance(raw_redis, RedisManager) else None
    redis_timeout = (
        raw_settings.redis_healthcheck_timeout_seconds
        if isinstance(raw_settings, Settings)
        else 3.0
    )

    db_status = await check_database_health(db_manager) if app_ready else "unavailable"
    redis_status = (
        await check_redis_health(redis_manager, timeout_seconds=redis_timeout)
        if app_ready
        else "unavailable"
    )

    overall_ok = app_ready and db_status == "ok" and redis_status == "ok"
    payload = HealthCheckResponse(
        status="ok" if overall_ok else "unavailable",
        check="ready",
        version=__version__,
        checks={
            "application": "ok" if app_ready else "unavailable",
            "database": db_status,
            "redis": redis_status,
        },
    )
    http_status = status.HTTP_200_OK if overall_ok else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(status_code=http_status, content=payload.model_dump())
