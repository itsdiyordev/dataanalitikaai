"""FastAPI dependencies for Authentication and reusable current-user resolution (TASK 1.8)."""

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.infrastructure.database.dependencies import get_db_session
from autonomous_data_analyst.infrastructure.redis.client import RedisManager
from autonomous_data_analyst.modules.audit.errors import AuditWriteError
from autonomous_data_analyst.modules.audit.ports import AuditRecorder
from autonomous_data_analyst.modules.identity.errors import (
    AuthNotConfiguredError,
    InvalidTokenError,
)
from autonomous_data_analyst.modules.identity.passwords import Argon2idPasswordHasher
from autonomous_data_analyst.modules.identity.ports import (
    AuthenticatedUser,
    PersonalWorkspaceProvisioner,
)
from autonomous_data_analyst.modules.identity.rate_limit import (
    RedisRateLimiter,
    resolve_rate_limit_hmac_key,
)
from autonomous_data_analyst.modules.identity.repository import (
    RefreshTokenRepository,
    UserRepository,
)
from autonomous_data_analyst.modules.identity.service import AuthService
from autonomous_data_analyst.modules.identity.tokens import JWTService


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings  # type: ignore[no-any-return]


def get_password_hasher(request: Request) -> Argon2idPasswordHasher:
    hasher: object = getattr(request.app.state, "password_hasher", None)
    if not isinstance(hasher, Argon2idPasswordHasher):
        raise AuthNotConfiguredError("Password hasher is not initialized.")
    return hasher


def get_jwt_service(request: Request) -> JWTService:
    service: object = getattr(request.app.state, "jwt_service", None)
    if not isinstance(service, JWTService):
        raise AuthNotConfiguredError("JWT authentication is not configured.")
    return service


def get_rate_limiter(request: Request) -> RedisRateLimiter:
    settings = get_app_settings(request)
    redis_manager: object = getattr(request.app.state, "redis_manager", None)
    client = redis_manager.client if isinstance(redis_manager, RedisManager) else None
    hmac_key = resolve_rate_limit_hmac_key(settings)
    return RedisRateLimiter(
        client,
        hmac_key=hmac_key,
        fail_closed=settings.rate_limit_fail_closed,
    )


def get_workspace_provisioner(request: Request) -> PersonalWorkspaceProvisioner:
    provisioner: object = getattr(request.app.state, "workspace_provisioner", None)
    if provisioner is None or not callable(
        getattr(provisioner, "provision_personal_workspace", None)
    ):
        raise AuthNotConfiguredError("Workspace provisioning service is not configured.")
    return provisioner  # type: ignore[return-value]


def get_audit_recorder(request: Request) -> AuditRecorder:
    recorder: object = getattr(request.app.state, "audit_service", None)
    if recorder is None or not callable(getattr(recorder, "record_event", None)):
        raise AuditWriteError("Audit service is not configured.")
    return recorder  # type: ignore[return-value]


def get_auth_service(
    request: Request,
    settings: Settings = Depends(get_app_settings),  # noqa: B008
    password_hasher: Argon2idPasswordHasher = Depends(get_password_hasher),  # noqa: B008
    jwt_service: JWTService = Depends(get_jwt_service),  # noqa: B008
    rate_limiter: RedisRateLimiter = Depends(get_rate_limiter),  # noqa: B008
    workspace_provisioner: PersonalWorkspaceProvisioner = Depends(get_workspace_provisioner),  # noqa: B008
    audit_recorder: AuditRecorder = Depends(get_audit_recorder),  # noqa: B008
) -> AuthService:
    return AuthService(
        settings=settings,
        user_repo=UserRepository(),
        refresh_repo=RefreshTokenRepository(),
        password_hasher=password_hasher,
        token_service=jwt_service,
        rate_limiter=rate_limiter,
        workspace_provisioner=workspace_provisioner,
        audit_recorder=audit_recorder,
    )


def _extract_bearer_token(request: Request) -> str:
    raw_auth = request.headers.get("authorization")
    if not raw_auth:
        raise InvalidTokenError()
    parts = raw_auth.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise InvalidTokenError()
    token = parts[1].strip()
    if not token:
        raise InvalidTokenError()
    return token


async def get_current_user(
    request: Request,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    auth_service: AuthService = Depends(get_auth_service),  # noqa: B008
) -> AuthenticatedUser:
    """Reusable FastAPI dependency returning verified active user context.

    Authentication only — does NOT perform Workspace / RBAC authorization (TASK 1.9).
    """
    bearer = _extract_bearer_token(request)
    return await auth_service.resolve_current_user(session, bearer_token=bearer)
