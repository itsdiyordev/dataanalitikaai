"""FastAPI dependencies for database manager and per-request AsyncSession."""

from collections.abc import AsyncIterator

from fastapi import HTTPException, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.database.session import session_scope


def get_db_manager(request: Request) -> DatabaseManager:
    """Return the application-scoped DatabaseManager or raise 503 if unconfigured."""
    manager: object = getattr(request.app.state, "db_manager", None)
    if not isinstance(manager, DatabaseManager):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database is not configured.",
        )
    return manager


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Yield one isolated AsyncSession per request without automatic commit."""
    manager = get_db_manager(request)
    async with session_scope(manager.session_factory) as session:
        yield session
