"""Thin FastAPI router exposing /api/v1/auth endpoints (TASK 1.8)."""

from fastapi import APIRouter, Depends, Request, Response, status
from fastapi.exceptions import RequestValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.infrastructure.database.dependencies import get_db_session
from autonomous_data_analyst.modules.identity.csrf import (
    clear_auth_cookies,
    extract_and_validate_csrf_double_submit,
    set_auth_cookies,
    validate_browser_origin,
)
from autonomous_data_analyst.modules.identity.dependencies import (
    get_app_settings,
    get_auth_service,
    get_current_user,
)
from autonomous_data_analyst.modules.identity.models import User
from autonomous_data_analyst.modules.identity.ports import AuthenticatedUser
from autonomous_data_analyst.modules.identity.schemas import (
    ApiMeta,
    AuthTokenEnvelope,
    AuthTokenResponse,
    LoginRequest,
    LogoutEnvelope,
    LogoutResponse,
    MeEnvelope,
    PublicUserResponse,
    RegisterEnvelope,
    RegisterRequest,
)
from autonomous_data_analyst.modules.identity.service import AuthService

router = APIRouter(prefix="/auth", tags=["authentication"])


def _meta(request: Request) -> ApiMeta:
    trace_id = getattr(request.state, "trace_id", None) or get_trace_id()
    return ApiMeta(trace_id=trace_id, api_version="v1")


def _to_public_user(user: User) -> PublicUserResponse:
    return PublicUserResponse(
        id=user.id,
        email=user.email_normalized,
        locale=user.locale,
        auth_provider=user.auth_provider,
        is_active=user.is_active,
        email_verified=False,
        created_at=user.created_at,
    )


def _client_ip(request: Request) -> str:
    return request.client.host if request.client and request.client.host else "unknown"


@router.post(
    "/register",
    response_model=RegisterEnvelope,
    status_code=status.HTTP_201_CREATED,
)
async def register(
    body: RegisterRequest,
    request: Request,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    auth_service: AuthService = Depends(get_auth_service),  # noqa: B008
) -> RegisterEnvelope:
    """Register a local user account (email verification is not implemented in TASK 1.8)."""
    try:
        user = await auth_service.register(
            session,
            raw_email=body.email,
            raw_password=body.password,
            locale=body.locale,
            client_ip=_client_ip(request),
        )
    except ValueError as exc:
        raise RequestValidationError(
            [{"loc": ("body", "email"), "msg": "Invalid email address.", "type": "value_error"}]
        ) from exc
    return RegisterEnvelope(data=_to_public_user(user), meta=_meta(request))


@router.post(
    "/login",
    response_model=AuthTokenEnvelope,
    status_code=status.HTTP_200_OK,
)
async def login(
    body: LoginRequest,
    request: Request,
    response: Response,
    settings: Settings = Depends(get_app_settings),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    auth_service: AuthService = Depends(get_auth_service),  # noqa: B008
) -> AuthTokenEnvelope:
    """Authenticate credentials, return short-lived access JWT, and set HttpOnly cookie."""
    issued = await auth_service.login(
        session,
        raw_email=body.email,
        raw_password=body.password,
        client_ip=_client_ip(request),
    )
    set_auth_cookies(
        response,
        settings=settings,
        refresh_token=issued.refresh_token,
        csrf_token=issued.csrf_token,
        refresh_max_age_seconds=issued.refresh_max_age_seconds,
    )
    return AuthTokenEnvelope(
        data=AuthTokenResponse(
            access_token=issued.access_token,
            expires_in=issued.access_expires_in,
            user=_to_public_user(issued.user),
        ),
        meta=_meta(request),
    )


@router.post(
    "/refresh",
    response_model=AuthTokenEnvelope,
    status_code=status.HTTP_200_OK,
)
async def refresh(
    request: Request,
    response: Response,
    settings: Settings = Depends(get_app_settings),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    auth_service: AuthService = Depends(get_auth_service),  # noqa: B008
) -> AuthTokenEnvelope:
    """Validate Origin + session-bound CSRF, rotate refresh cookie, and issue new access JWT."""
    validate_browser_origin(request, settings)
    csrf_token = extract_and_validate_csrf_double_submit(request, settings)
    raw_refresh = request.cookies.get(settings.auth_refresh_cookie_name)
    issued = await auth_service.refresh(
        session,
        raw_refresh_token=raw_refresh,
        presented_csrf_token=csrf_token,
    )
    set_auth_cookies(
        response,
        settings=settings,
        refresh_token=issued.refresh_token,
        csrf_token=issued.csrf_token,
        refresh_max_age_seconds=issued.refresh_max_age_seconds,
    )
    return AuthTokenEnvelope(
        data=AuthTokenResponse(
            access_token=issued.access_token,
            expires_in=issued.access_expires_in,
            user=_to_public_user(issued.user),
        ),
        meta=_meta(request),
    )


@router.post(
    "/logout",
    response_model=LogoutEnvelope,
    status_code=status.HTTP_200_OK,
)
async def logout(
    request: Request,
    response: Response,
    settings: Settings = Depends(get_app_settings),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    auth_service: AuthService = Depends(get_auth_service),  # noqa: B008
) -> LogoutEnvelope:
    """Idempotently revoke the current refresh-token family and clear auth cookies."""
    raw_refresh = request.cookies.get(settings.auth_refresh_cookie_name)
    presented_csrf: str | None = None
    if raw_refresh:
        validate_browser_origin(request, settings)
        presented_csrf = extract_and_validate_csrf_double_submit(request, settings)

    revoked = await auth_service.logout(
        session,
        raw_refresh_token=raw_refresh,
        presented_csrf_token=presented_csrf,
    )
    clear_auth_cookies(response, settings=settings)
    return LogoutEnvelope(data=LogoutResponse(revoked=revoked), meta=_meta(request))


@router.get(
    "/me",
    response_model=MeEnvelope,
    status_code=status.HTTP_200_OK,
)
async def me(
    request: Request,
    current_user: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    auth_service: AuthService = Depends(get_auth_service),  # noqa: B008
) -> MeEnvelope:
    """Return safe public information for the currently authenticated active user."""
    user = await auth_service.get_public_user(session, user_id=current_user.id)
    return MeEnvelope(data=_to_public_user(user), meta=_meta(request))
