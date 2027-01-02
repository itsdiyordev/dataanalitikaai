"""Dataset Registry & Versioning Foundation module (MOD-05, FR-014/018/019).

Keep package root side-effect-free with respect to ORM models, database sessions,
workspaces, and FastAPI dependencies so importing ``modules.datasets.models`` from
``model_registry`` never triggers circular imports.
"""

from autonomous_data_analyst.modules.datasets.enums import (
    ALLOWED_DATASET_TRANSITIONS,
    ALLOWED_VERSION_TRANSITIONS,
    DatasetFileFormat,
    DatasetStatus,
    DatasetVersionStatus,
)

__all__ = [
    "ALLOWED_DATASET_TRANSITIONS",
    "ALLOWED_VERSION_TRANSITIONS",
    "DatasetFileFormat",
    "DatasetStatus",
    "DatasetVersionStatus",
]
