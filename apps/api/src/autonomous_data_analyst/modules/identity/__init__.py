"""Identity & Authentication module (BCM-01, TASK 1.8, OD-002 / ADR-002)."""

from autonomous_data_analyst.modules.identity.dependencies import get_current_user
from autonomous_data_analyst.modules.identity.ports import AuthenticatedUser, AuthProvider
from autonomous_data_analyst.modules.identity.router import router

__all__ = ["AuthProvider", "AuthenticatedUser", "get_current_user", "router"]
