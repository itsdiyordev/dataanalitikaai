"""Explicit registry exposing SQLAlchemy metadata to Alembic migrations.

Future domain model modules will be explicitly imported here when introduced.
Do NOT recursively auto-import modules or add placeholder domain tables.
"""

from sqlalchemy import MetaData

from autonomous_data_analyst.infrastructure.database.base import Base
from autonomous_data_analyst.infrastructure.outbox import models as _outbox_models  # noqa: F401
from autonomous_data_analyst.modules.audit import models as _audit_models  # noqa: F401
from autonomous_data_analyst.modules.datasets import idempotency as _upload_idem_models  # noqa: F401
from autonomous_data_analyst.modules.datasets import models as _dataset_models  # noqa: F401
from autonomous_data_analyst.modules.identity import models as _identity_models  # noqa: F401
from autonomous_data_analyst.modules.workspaces import models as _workspace_models  # noqa: F401


def get_target_metadata() -> MetaData:
    """Return the centralized MetaData registered for Alembic autogenerate."""
    return Base.metadata
