"""Async SQLAlchemy engine factory and application-scoped DatabaseManager."""

from dataclasses import dataclass

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.infrastructure.database.session import create_session_factory

REQUIRED_ASYNC_DIALECT = "postgresql+psycopg"


def redact_database_url(raw_url: str) -> str:
    """Render a database URL with password masked for safe diagnostic references."""
    try:
        return make_url(raw_url).render_as_string(hide_password=True)
    except Exception:
        return "<invalid-database-url>"


def create_database_engine(settings: Settings) -> AsyncEngine:
    """Build a single application-scoped AsyncEngine configured for Psycopg 3.

    Raises:
        ValueError: If DATABASE_URL is missing or does not use ``postgresql+psycopg``.
    """
    if settings.database_url is None:
        raise ValueError("DATABASE_URL is not configured.")

    raw_url = settings.database_url.get_secret_value()
    parsed = make_url(raw_url)
    if parsed.drivername != REQUIRED_ASYNC_DIALECT:
        raise ValueError(
            f"Unsupported database dialect {parsed.drivername!r}; "
            f"expected {REQUIRED_ASYNC_DIALECT!r}."
        )

    connect_args: dict[str, object] = {
        "connect_timeout": settings.db_connect_timeout_seconds,
        "options": f"-c statement_timeout={settings.db_statement_timeout_ms}",
    }

    return create_async_engine(
        raw_url,
        echo=False,
        pool_pre_ping=settings.db_pool_pre_ping,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_timeout=settings.db_pool_timeout,
        pool_recycle=settings.db_pool_recycle,
        connect_args=connect_args,
    )


@dataclass(slots=True)
class DatabaseManager:
    """Holds one application-scoped AsyncEngine and its AsyncSession factory."""

    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]

    @classmethod
    def from_settings(cls, settings: Settings) -> "DatabaseManager":
        """Create a DatabaseManager from validated application settings."""
        engine = create_database_engine(settings)
        return cls(engine=engine, session_factory=create_session_factory(engine))

    async def dispose(self) -> None:
        """Close pooled connections and release underlying engine resources."""
        await self.engine.dispose()
