"""Centralized API error envelope and exception handlers."""

import logging
from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from starlette.exceptions import HTTPException as StarletteHTTPException

from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.modules.audit.errors import AuditError
from autonomous_data_analyst.modules.datasets.errors import DatasetError
from autonomous_data_analyst.modules.identity.errors import AuthError
from autonomous_data_analyst.modules.workspaces.errors import WorkspaceError

logger = logging.getLogger("autonomous_data_analyst.errors")

_HTTP_STATUS_CODES: dict[int, tuple[str, bool]] = {
    400: ("BAD_REQUEST", False),
    401: ("UNAUTHORIZED", False),
    403: ("FORBIDDEN", False),
    404: ("NOT_FOUND", False),
    405: ("METHOD_NOT_ALLOWED", False),
    409: ("CONFLICT", False),
    413: ("PAYLOAD_TOO_LARGE", False),
    422: ("VALIDATION_ERROR", False),
    429: ("RATE_LIMITED", True),
    500: ("INTERNAL_SERVER_ERROR", True),
    502: ("BAD_GATEWAY", True),
    503: ("SERVICE_UNAVAILABLE", True),
    504: ("GATEWAY_TIMEOUT", True),
}


class ErrorDetail(BaseModel):
    """Standardized error payload matching docs/22_API_AND_INTERNAL_CONTRACTS.md."""

    code: str
    message: str
    details: dict[str, Any] | list[dict[str, Any]] | None = None
    retryable: bool = False


class ErrorMeta(BaseModel):
    """Metadata attached to every error response."""

    trace_id: str | None


class ErrorEnvelope(BaseModel):
    """Top-level API error response envelope."""

    error: ErrorDetail
    meta: ErrorMeta


def _resolve_trace_id(request: Request) -> str | None:
    state_trace_id = getattr(request.state, "trace_id", None)
    if isinstance(state_trace_id, str) and state_trace_id:
        return state_trace_id
    return get_trace_id()


def _build_error_response(
    *,
    request: Request,
    status_code: int,
    code: str,
    message: str,
    details: dict[str, Any] | list[dict[str, Any]] | None = None,
    retryable: bool = False,
) -> JSONResponse:
    envelope = ErrorEnvelope(
        error=ErrorDetail(code=code, message=message, details=details, retryable=retryable),
        meta=ErrorMeta(trace_id=_resolve_trace_id(request)),
    )
    return JSONResponse(status_code=status_code, content=envelope.model_dump())


def _sanitize_validation_errors(exc: RequestValidationError) -> list[dict[str, Any]]:
    sanitized: list[dict[str, Any]] = []
    for err in exc.errors():
        loc = [str(part) for part in err.get("loc", ())]
        sanitized.append(
            {
                "loc": loc,
                "type": str(err.get("type", "value_error")),
                "message": str(err.get("msg", "Invalid value.")),
            }
        )
    return sanitized


def register_exception_handlers(app: FastAPI) -> None:
    """Register standardized handlers for domain, validation, HTTP, and unexpected exceptions."""

    @app.exception_handler(DatasetError)
    async def dataset_exception_handler(
        request: Request,
        exc: DatasetError,
    ) -> JSONResponse:
        return _build_error_response(
            request=request,
            status_code=exc.status_code,
            code=exc.code,
            message=exc.message,
            retryable=exc.retryable,
        )

    @app.exception_handler(AuditError)
    async def audit_exception_handler(
        request: Request,
        exc: AuditError,
    ) -> JSONResponse:
        return _build_error_response(
            request=request,
            status_code=exc.status_code,
            code=exc.code,
            message=exc.message,
            retryable=exc.retryable,
        )

    @app.exception_handler(AuthError)
    async def auth_exception_handler(
        request: Request,
        exc: AuthError,
    ) -> JSONResponse:
        return _build_error_response(
            request=request,
            status_code=exc.status_code,
            code=exc.code,
            message=exc.message,
            retryable=exc.retryable,
        )

    @app.exception_handler(WorkspaceError)
    async def workspace_exception_handler(
        request: Request,
        exc: WorkspaceError,
    ) -> JSONResponse:
        return _build_error_response(
            request=request,
            status_code=exc.status_code,
            code=exc.code,
            message=exc.message,
            retryable=exc.retryable,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        return _build_error_response(
            request=request,
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="VALIDATION_ERROR",
            message="Request validation failed.",
            details=_sanitize_validation_errors(exc),
            retryable=False,
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        code, retryable = _HTTP_STATUS_CODES.get(
            exc.status_code,
            ("HTTP_ERROR", exc.status_code >= 500),
        )
        safe_message = (
            str(exc.detail)
            if exc.status_code < 500 and isinstance(exc.detail, str)
            else "Request could not be completed."
        )
        return _build_error_response(
            request=request,
            status_code=exc.status_code,
            code=code,
            message=safe_message,
            retryable=retryable,
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(
        request: Request,
        exc: Exception,
    ) -> JSONResponse:
        logger.exception(
            "Unhandled application exception",
            extra={
                "event": "unhandled_exception",
                "method": request.method,
                "path": request.url.path,
                "error_type": type(exc).__name__,
                "trace_id": _resolve_trace_id(request),
            },
        )
        return _build_error_response(
            request=request,
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            code="INTERNAL_SERVER_ERROR",
            message="An unexpected internal error occurred.",
            retryable=True,
        )
