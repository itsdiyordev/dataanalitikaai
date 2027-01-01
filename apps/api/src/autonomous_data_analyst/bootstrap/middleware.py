"""Request correlation, timing, and baseline security header ASGI middleware."""

import logging
import re
import time
from typing import Any
from uuid import uuid4

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from autonomous_data_analyst.bootstrap.logging import reset_trace_id, set_trace_id

logger = logging.getLogger("autonomous_data_analyst.http")

_TRACE_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")
_SECURITY_HEADERS: tuple[tuple[bytes, bytes], ...] = (
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"referrer-policy", b"no-referrer"),
)


def _generate_trace_id() -> str:
    return f"req_{uuid4().hex}"


def _extract_valid_trace_id(
    headers: list[tuple[bytes, bytes]],
    *,
    header_name_lower: bytes,
    max_length: int,
) -> str:
    for name, value in headers:
        if name.lower() == header_name_lower:
            try:
                candidate = value.decode("ascii").strip()
            except UnicodeDecodeError:
                return _generate_trace_id()
            if (
                1 <= len(candidate) <= max_length
                and _TRACE_ID_PATTERN.fullmatch(candidate) is not None
            ):
                return candidate
            return _generate_trace_id()
    return _generate_trace_id()


class RequestContextMiddleware:
    """Pure ASGI middleware managing trace ID propagation, timing, and security headers.

    Never logs request/response bodies, Authorization headers, cookies, or secrets.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        trace_id_header: str = "X-Request-Id",
        trace_id_max_length: int = 64,
    ) -> None:
        self._app = app
        self._header_name_lower = trace_id_header.lower().encode("ascii")
        self._max_length = trace_id_max_length

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        headers: list[tuple[bytes, bytes]] = scope.get("headers", [])
        trace_id = _extract_valid_trace_id(
            headers,
            header_name_lower=self._header_name_lower,
            max_length=self._max_length,
        )
        token = set_trace_id(trace_id)
        scope.setdefault("state", {})["trace_id"] = trace_id

        start = time.perf_counter()
        status_code = 500
        method: str = scope.get("method", "UNKNOWN")
        path: str = scope.get("path", "")

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                raw_headers: list[tuple[bytes, bytes]] = list(message.get("headers", []))
                raw_headers = [
                    (k, v) for k, v in raw_headers if k.lower() != self._header_name_lower
                ]
                raw_headers.append((self._header_name_lower, trace_id.encode("ascii")))
                existing_keys = {k.lower() for k, _ in raw_headers}
                for sec_key, sec_val in _SECURITY_HEADERS:
                    if sec_key not in existing_keys:
                        raw_headers.append((sec_key, sec_val))
                message["headers"] = raw_headers
            await send(message)

        try:
            await self._app(scope, receive, send_wrapper)
        finally:
            latency_ms = round((time.perf_counter() - start) * 1000, 2)
            log_extra: dict[str, Any] = {
                "event": "http_request_completed",
                "method": method,
                "path": path,
                "status_code": status_code,
                "latency_ms": latency_ms,
                "trace_id": trace_id,
            }
            logger.info("HTTP request completed", extra=log_extra)
            reset_trace_id(token)
