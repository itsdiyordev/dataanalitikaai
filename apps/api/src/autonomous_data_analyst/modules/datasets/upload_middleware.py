"""Pre-parse ASGI upload admission and body-limit envelope middleware (TASK 2.2).

Why this minimal middleware exists alongside FastAPI's native route-level
``max_body_size`` and ``form_limits``:
1. FastAPI's native ``RequestBodyLimitMiddleware`` limits the size of each request
   (both ``Content-Length`` and streamed/chunked bytes), but does NOT limit how
   many concurrent multipart uploads are parsed and spooled simultaneously across
   the process. This middleware enforces ``GlobalUploadAdmissionGuard`` *before*
   routing or multipart parsing starts.
2. Malformed/oversized ``Content-Length`` values are rejected immediately with
   zero body bytes read and standardized JSON ``ErrorEnvelope`` responses.
3. Starlette's ``RequestBodyLimitMiddleware`` emits ``PlainTextResponse(413)``
   directly, bypassing FastAPI exception handlers; this middleware rewrites that
   response into the platform's standardized JSON ``413 UPLOAD_TOO_LARGE``
   envelope with ``trace_id``.

This middleware does NOT implement a custom multipart parser and does NOT
duplicate Authentication, CSRF, CORS, or ``WorkspaceContext`` logic.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from typing import Any

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from autonomous_data_analyst.bootstrap.logging import get_trace_id

logger = logging.getLogger("autonomous_data_analyst.uploads")

# Match EVERY path shape that Starlette/FastAPI can route to either upload endpoint,
# including invalid/non-canonical dataset_id segments and optional trailing slashes.
# FastAPI parses multipart bodies BEFORE validating path UUIDs or solving dependencies,
# so pre-parse admission MUST NOT depend on canonical UUID matching.
_UPLOAD_PATH_RE = re.compile(r"^/api/v1/datasets/(?:uploads|[^/]+/versions/uploads)/?$")


class GlobalUploadAdmissionGuard:
    """Process-local pre-parse concurrency guard bounding in-flight multipart parsing."""

    def __init__(self, max_concurrent: int) -> None:
        self._max_concurrent = max_concurrent
        self._active = 0
        self._lock = asyncio.Lock()

    @property
    def active_count(self) -> int:
        return self._active

    async def try_acquire(self) -> bool:
        async with self._lock:
            if self._active >= self._max_concurrent:
                return False
            self._active += 1
            return True

    async def release(self) -> None:
        async with self._lock:
            if self._active > 0:
                self._active -= 1


def _build_json_error_bytes(
    *,
    code: str,
    message: str,
    trace_id: str | None,
    retryable: bool = False,
) -> bytes:
    payload: dict[str, Any] = {
        "error": {
            "code": code,
            "message": message,
            "details": None,
            "retryable": retryable,
        },
        "meta": {"trace_id": trace_id},
    }
    return json.dumps(payload).encode("utf-8")


async def _send_json_error(
    send: Send,
    *,
    status_code: int,
    code: str,
    message: str,
    trace_id: str | None,
    retryable: bool = False,
) -> None:
    body = _build_json_error_bytes(
        code=code,
        message=message,
        trace_id=trace_id,
        retryable=retryable,
    )
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body, "more_body": False})


class UploadAdmissionMiddleware:
    """Enforces pre-parse concurrency admission, Content-Length checks, and JSON 413."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        admission_guard: GlobalUploadAdmissionGuard,
        max_body_size: int,
    ) -> None:
        self._app = app
        self._admission_guard = admission_guard
        self._max_body_size = max_body_size

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        method = scope.get("method", "")
        path = scope.get("path", "")
        if method != "POST" or _UPLOAD_PATH_RE.fullmatch(path) is None:
            await self._app(scope, receive, send)
            return

        trace_id: str | None = scope.get("state", {}).get("trace_id") or get_trace_id()

        # Reject invalid or oversized Content-Length BEFORE acquiring slots or reading body bytes.
        raw_cl = Headers(scope=scope).get("content-length")
        if raw_cl is not None:
            try:
                content_length = int(raw_cl.strip())
            except ValueError:
                await _send_json_error(
                    send,
                    status_code=400,
                    code="BAD_REQUEST",
                    message="Invalid Content-Length header.",
                    trace_id=trace_id,
                )
                return
            if content_length < 0:
                await _send_json_error(
                    send,
                    status_code=400,
                    code="BAD_REQUEST",
                    message="Invalid Content-Length header.",
                    trace_id=trace_id,
                )
                return
            if content_length > self._max_body_size:
                logger.info(
                    "Upload rejected before parsing (Content-Length exceeds max_body_size)",
                    extra={
                        "event": "upload_body_limit_rejected",
                        "content_length": content_length,
                        "max_body_size": self._max_body_size,
                        "trace_id": trace_id,
                    },
                )
                await _send_json_error(
                    send,
                    status_code=413,
                    code="UPLOAD_TOO_LARGE",
                    message="Uploaded file exceeds the maximum allowed size.",
                    trace_id=trace_id,
                )
                return

        acquired = await self._admission_guard.try_acquire()
        if not acquired:
            logger.warning(
                "Upload rejected before parsing (global pre-parse concurrency saturated)",
                extra={
                    "event": "upload_admission_rejected",
                    "trace_id": trace_id,
                },
            )
            await _send_json_error(
                send,
                status_code=429,
                code="UPLOAD_CONCURRENCY_LIMIT",
                message="Too many concurrent uploads in progress. Please retry later.",
                trace_id=trace_id,
                retryable=True,
            )
            return

        # Rewrite Starlette RequestBodyLimitMiddleware's PlainTextResponse(413) into
        # our standard JSON ErrorEnvelope so chunked/no-Content-Length rejections stay uniform.
        rewriting_413 = False

        async def send_wrapper(message: Message) -> None:
            nonlocal rewriting_413
            if message["type"] == "http.response.start":
                status_code = int(message.get("status", 200))
                headers = Headers(raw=list(message.get("headers", [])))
                content_type = headers.get("content-type", "")
                if status_code == 413 and content_type.startswith("text/plain"):
                    rewriting_413 = True
                    logger.info(
                        "Upload rejected by ASGI body limit middleware",
                        extra={
                            "event": "upload_body_limit_rejected",
                            "max_body_size": self._max_body_size,
                            "trace_id": trace_id,
                        },
                    )
                    await _send_json_error(
                        send,
                        status_code=413,
                        code="UPLOAD_TOO_LARGE",
                        message="Uploaded file exceeds the maximum allowed size.",
                        trace_id=trace_id,
                    )
                    return
            elif message["type"] == "http.response.body" and rewriting_413:
                return
            await send(message)

        try:
            await self._app(scope, receive, send_wrapper)
        finally:
            await self._admission_guard.release()
