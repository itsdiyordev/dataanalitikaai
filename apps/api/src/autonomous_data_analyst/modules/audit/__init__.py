"""Base Audit Trail Foundation module (FR-083, SEC-019, BCM-14, MOD-28).

Keep package root side-effect-free with respect to ORM models, database sessions,
identity, workspaces, and FastAPI dependencies to prevent circular imports.
"""

from autonomous_data_analyst.modules.audit.hashing import (
    GENESIS_HASH,
    GLOBAL_CHAIN_SCOPE_KEY,
    HASH_VERSION,
)
from autonomous_data_analyst.modules.audit.schemas import (
    AuditAction,
    AuditEventInput,
    AuditStatus,
)

__all__ = [
    "GENESIS_HASH",
    "GLOBAL_CHAIN_SCOPE_KEY",
    "HASH_VERSION",
    "AuditAction",
    "AuditEventInput",
    "AuditStatus",
]
