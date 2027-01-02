"""Integration tests for FastAPI app factory, metadata, routing, and health endpoints."""

from fastapi import APIRouter
from fastapi.testclient import TestClient

from autonomous_data_analyst import __version__
from autonomous_data_analyst.bootstrap.app import API_V1_PREFIX, create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.main import app as main_app


def test_main_asgi_app_is_importable_and_has_metadata() -> None:
    assert main_app.title == "Autonomous AI Data Analyst Platform"
    assert main_app.version == __version__


def test_docs_exposed_in_development_and_hidden_in_production() -> None:
    dev_app = create_app(Settings(_env_file=None, APP_ENV=AppEnv.DEVELOPMENT))
    with TestClient(dev_app) as client:
        assert client.get("/openapi.json").status_code == 200
        assert client.get("/docs").status_code == 200

    prod_app = create_app(
        Settings(
            _env_file=None,
            APP_ENV=AppEnv.PRODUCTION,
            API_CORS_ORIGINS="https://app.example.com",
            JWT_SIGNING_KEY="p" * 40,
            AUTH_RATE_LIMIT_HMAC_KEY="h" * 40,
            AUTH_COOKIE_SECURE=True,
        )
    )
    with TestClient(prod_app) as client:
        assert client.get("/openapi.json").status_code == 404
        assert client.get("/docs").status_code == 404


def test_health_live_and_ready_honestly_report_unconfigured_infra() -> None:
    app = create_app(Settings(_env_file=None, APP_ENV=AppEnv.TEST, DATABASE_URL=None))
    with TestClient(app) as client:
        live = client.get("/health/live")
        assert live.status_code == 200
        assert live.json() == {
            "status": "ok",
            "check": "live",
            "version": __version__,
            "checks": {"application": "ok"},
        }

        ready = client.get("/health/ready")
        assert ready.status_code == 503
        assert ready.json() == {
            "status": "unavailable",
            "check": "ready",
            "version": __version__,
            "checks": {
                "application": "ok",
                "database": "not_configured",
                "redis": "not_configured",
            },
        }


def test_health_ready_returns_503_before_lifespan_startup() -> None:
    app = create_app(Settings(_env_file=None, APP_ENV=AppEnv.TEST))
    client = TestClient(app)
    ready = client.get("/health/ready")
    assert ready.status_code == 503
    assert ready.json()["status"] == "unavailable"


def test_health_responses_do_not_expose_settings_or_secrets() -> None:
    app = create_app(Settings(_env_file=None, APP_ENV=AppEnv.TEST))
    with TestClient(app) as client:
        body = client.get("/health/ready").text.lower()
        for forbidden in ("password", "secret", "api_key", "jwt", "token"):
            assert forbidden not in body


def test_versioned_api_router_registration_works() -> None:
    app = create_app(Settings(_env_file=None, APP_ENV=AppEnv.TEST))
    probe_router = APIRouter(prefix=f"{API_V1_PREFIX}/_probe")

    @probe_router.get("/ping")
    async def ping() -> dict[str, str]:
        return {"pong": "ok"}

    app.include_router(probe_router)
    with TestClient(app) as client:
        resp = client.get("/api/v1/_probe/ping")
        assert resp.status_code == 200
        assert resp.json() == {"pong": "ok"}
