"""Integration tests for trace ID middleware, concurrency isolation, CORS, and error envelopes."""

import asyncio

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from pydantic import BaseModel

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.bootstrap.logging import get_trace_id


class _SamplePayload(BaseModel):
    count: int


def _build_test_app():
    app = create_app(
        Settings(
            _env_file=None,
            APP_ENV=AppEnv.TEST,
            API_CORS_ORIGINS="https://app.example.com",
        )
    )

    @app.get("/_test/echo-trace")
    async def echo_trace() -> dict[str, str | None]:
        await asyncio.sleep(0.01)
        return {"trace_id": get_trace_id()}

    @app.post("/_test/validate")
    async def validate_item(payload: _SamplePayload) -> dict[str, int]:
        return {"count": payload.count}

    @app.get("/_test/http-error")
    async def http_error() -> None:
        raise HTTPException(status_code=403, detail="Access denied.")

    @app.get("/_test/unhandled")
    async def unhandled_error() -> None:
        raise RuntimeError("sensitive internal detail C:\\secret\\file.py")

    return app


def test_trace_id_generated_and_security_headers_attached() -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.get("/_test/echo-trace")
        assert resp.status_code == 200
        header_trace = resp.headers["X-Request-Id"]
        assert header_trace.startswith("req_")
        assert resp.json()["trace_id"] == header_trace
        assert resp.headers["x-content-type-options"] == "nosniff"
        assert resp.headers["x-frame-options"] == "DENY"
        assert resp.headers["referrer-policy"] == "no-referrer"


def test_valid_incoming_trace_id_is_propagated() -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.get("/_test/echo-trace", headers={"X-Request-Id": "client-trace_01.ok"})
        assert resp.status_code == 200
        assert resp.headers["X-Request-Id"] == "client-trace_01.ok"
        assert resp.json()["trace_id"] == "client-trace_01.ok"


@pytest.mark.parametrize(
    "bad_trace",
    [
        "invalid spaces",
        "bad/slash<script>",
        "a" * 65,
    ],
)
def test_invalid_incoming_trace_id_is_replaced_safely(bad_trace: str) -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.get("/_test/echo-trace", headers={"X-Request-Id": bad_trace})
        assert resp.status_code == 200
        returned = resp.headers["X-Request-Id"]
        assert returned != bad_trace
        assert returned.startswith("req_")
        assert resp.json()["trace_id"] == returned


@pytest.mark.anyio
async def test_concurrent_requests_do_not_leak_trace_context() -> None:
    app = _build_test_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        trace_ids = [f"req_concurrent_{i}" for i in range(10)]
        responses = await asyncio.gather(
            *[client.get("/_test/echo-trace", headers={"X-Request-Id": tid}) for tid in trace_ids]
        )
    for tid, resp in zip(trace_ids, responses, strict=True):
        assert resp.status_code == 200
        assert resp.headers["X-Request-Id"] == tid
        assert resp.json()["trace_id"] == tid
    assert get_trace_id() is None


def test_validation_error_uses_standard_envelope() -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.post(
            "/_test/validate",
            json={"count": "not-an-int"},
            headers={"X-Request-Id": "req_val_01"},
        )
        assert resp.status_code == 422
        body = resp.json()
        assert body["error"]["code"] == "VALIDATION_ERROR"
        assert body["error"]["retryable"] is False
        assert isinstance(body["error"]["details"], list)
        assert body["meta"]["trace_id"] == "req_val_01"


def test_http_exception_uses_standard_envelope() -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.get("/_test/http-error", headers={"X-Request-Id": "req_http_01"})
        assert resp.status_code == 403
        body = resp.json()
        assert body == {
            "error": {
                "code": "FORBIDDEN",
                "message": "Access denied.",
                "details": None,
                "retryable": False,
            },
            "meta": {"trace_id": "req_http_01"},
        }


def test_unhandled_exception_hides_internal_details() -> None:
    app = _build_test_app()
    with TestClient(app, raise_server_exceptions=False) as client:
        resp = client.get("/_test/unhandled", headers={"X-Request-Id": "req_500_01"})
        assert resp.status_code == 500
        body = resp.json()
        assert body["error"]["code"] == "INTERNAL_SERVER_ERROR"
        assert body["error"]["retryable"] is True
        assert body["meta"]["trace_id"] == "req_500_01"
        assert "secret" not in resp.text.lower()
        assert "traceback" not in resp.text.lower()
        assert "runtimeerror" not in resp.text.lower()


def test_cors_allows_configured_origin_and_blocks_unknown_origin() -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        allowed = client.options(
            "/health/live",
            headers={
                "Origin": "https://app.example.com",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert allowed.headers.get("access-control-allow-origin") == "https://app.example.com"
        assert allowed.headers.get("access-control-allow-credentials") == "true"

        denied = client.options(
            "/health/live",
            headers={
                "Origin": "https://evil.example.org",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert "access-control-allow-origin" not in denied.headers
