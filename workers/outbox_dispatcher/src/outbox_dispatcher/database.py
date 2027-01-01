"""Independent async PostgreSQL engine factory for the Outbox Dispatcher."""

from dataclasses import dataclass

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from outbox_dispatcher.settings import REQUIRED_ASYNC_DIALECT, DispatcherSettings


def create_dispatcher_engine(settings: DispatcherSettings) -> AsyncEngine:
    """Build an AsyncEngine configured strictly for ``postgresql+psycopg://``."""
    if settings.outbox_database_url is None:
        raise ValueError("OUTBOX_DATABASE_URL is not configured.")

    raw_url = settings.outbox_database_url.get_secret_value()
    parsed = make_url(raw_url)
    if parsed.drivername != REQUIRED_ASYNC_DIALECT:
        raise ValueError(
            f"Unsupported dialect {parsed.drivername!r}; expected {REQUIRED_ASYNC_DIALECT!r}."
        )

    return create_async_engine(
        raw_url,
        echo=False,
        pool_pre_ping=True,
        pool_size=settings.outbox_db_pool_size,
        max_overflow=settings.outbox_db_max_overflow,
        connect_args={
            "connect_timeout": settings.outbox_db_connect_timeout_seconds,
            "options": f"-c statement_timeout={settings.outbox_db_statement_timeout_ms}",
        },
    )


@dataclass(slots=True)
class DispatcherDatabaseManager:
    """Application-scoped database engine & session factory for the Dispatcher."""

    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]

    @classmethod
    def from_settings(cls, settings: DispatcherSettings) -> "DispatcherDatabaseManager":
        engine = create_dispatcher_engine(settings)
        factory = async_sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
        return cls(engine=engine, session_factory=factory)

    async def dispose(self) -> None:
        await self.engine.dispose()
