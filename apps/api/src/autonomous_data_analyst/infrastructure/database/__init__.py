"""PostgreSQL / SQLAlchemy 2.1 async database foundation."""

from autonomous_data_analyst.infrastructure.database.base import Base, metadata
from autonomous_data_analyst.infrastructure.database.dependencies import (
    get_db_manager,
    get_db_session,
)
from autonomous_data_analyst.infrastructure.database.engine import (
    DatabaseManager,
    create_database_engine,
    redact_database_url,
)
from autonomous_data_analyst.infrastructure.database.health import (
    DatabaseHealthStatus,
    check_database_health,
)
from autonomous_data_analyst.infrastructure.database.model_registry import get_target_metadata
from autonomous_data_analyst.infrastructure.database.session import (
    create_session_factory,
    session_scope,
)

__all__ = [
    "Base",
    "DatabaseHealthStatus",
    "DatabaseManager",
    "check_database_health",
    "create_database_engine",
    "create_session_factory",
    "get_db_manager",
    "get_db_session",
    "get_target_metadata",
    "metadata",
    "redact_database_url",
    "session_scope",
]
