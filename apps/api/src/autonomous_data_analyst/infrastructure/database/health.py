"""Database connectivity probe used by readiness health endpoints."""

import logging
from typing import Literal

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager

logger = logging.getLogger("autonomous_data_analyst.database")

DatabaseHealthStatus = Literal["ok", "unavailable", "not_configured"]


async def check_database_health(manager: DatabaseManager | None) -> DatabaseHealthStatus:
    """Execute ``SELECT 1`` against PostgreSQL without leaking connection details."""
    if manager is None:
        return "not_configured"
    try:
        async with manager.engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            value = result.scalar_one()
            return "ok" if value == 1 else "unavailable"
    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        logger.warning(
            "Database readiness check failed",
            extra={
                "event": "db_readiness_failed",
                "error_type": type(exc).__name__,
            },
        )
        return "unavailable"
