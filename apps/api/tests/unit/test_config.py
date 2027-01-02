"""Unit tests for centralized Pydantic Settings configuration."""

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.bootstrap.config import AppEnv, Settings


def test_settings_safe_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "APP_NAME",
        "APP_ENV",
        "APP_DEBUG",
        "APP_DEFAULT_LOCALE",
        "API_CORS_ORIGINS",
        "API_CORS_ALLOW_CREDENTIALS",
        "LOG_LEVEL",
        "OPENAPI_ENABLED",
    ):
        monkeypatch.delenv(key, raising=False)

    settings = Settings(_env_file=None)
    assert settings.app_env is AppEnv.DEVELOPMENT
    assert settings.app_debug is False
    assert settings.app_default_locale == "en"
    assert settings.api_cors_origins == ["http://localhost:3000"]
    assert settings.api_cors_allow_credentials is True
    assert settings.log_level == "INFO"
    assert settings.docs_enabled is True


def test_settings_parse_cors_origins_csv_and_normalize() -> None:
    settings = Settings(
        _env_file=None,
        API_CORS_ORIGINS="https://app.example.com/, http://localhost:3000/ ",
    )
    assert settings.api_cors_origins == [
        "https://app.example.com",
        "http://localhost:3000",
    ]


def test_settings_reject_invalid_cors_origin() -> None:
    with pytest.raises(ValidationError, match="Invalid CORS origin URL"):
        Settings(_env_file=None, API_CORS_ORIGINS="not-a-url")


def test_settings_reject_wildcard_cors_with_credentials() -> None:
    with pytest.raises(ValidationError, match="Wildcard CORS origin"):
        Settings(
            _env_file=None,
            API_CORS_ORIGINS="*",
            API_CORS_ALLOW_CREDENTIALS=True,
        )


def test_settings_allow_wildcard_cors_without_credentials() -> None:
    settings = Settings(
        _env_file=None,
        API_CORS_ORIGINS="*",
        API_CORS_ALLOW_CREDENTIALS=False,
    )
    assert settings.api_cors_origins == ["*"]


def test_settings_reject_debug_in_production() -> None:
    with pytest.raises(ValidationError, match="APP_DEBUG must be false in production"):
        Settings(_env_file=None, APP_ENV="production", APP_DEBUG=True)


def test_settings_production_defaults_disable_docs_and_require_cors() -> None:
    prod_key = "a" * 40
    prod_hmac_key = "h" * 40
    settings = Settings(
        _env_file=None,
        APP_ENV="production",
        API_CORS_ORIGINS="https://app.example.com",
        JWT_SIGNING_KEY=prod_key,
        AUTH_RATE_LIMIT_HMAC_KEY=prod_hmac_key,
        AUTH_COOKIE_SECURE=True,
    )
    assert settings.docs_enabled is False
    assert settings.app_debug is False
    assert settings.rate_limit_fail_closed is True

    with pytest.raises(ValidationError, match="explicit origins in production"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="",
            JWT_SIGNING_KEY=prod_key,
            AUTH_RATE_LIMIT_HMAC_KEY=prod_hmac_key,
            AUTH_COOKIE_SECURE=True,
        )

    with pytest.raises(ValidationError, match="JWT_SIGNING_KEY is required in production"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="https://app.example.com",
            AUTH_RATE_LIMIT_HMAC_KEY=prod_hmac_key,
            AUTH_COOKIE_SECURE=True,
        )

    with pytest.raises(ValidationError, match="placeholder value in production"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="https://app.example.com",
            JWT_SIGNING_KEY="change_me_" + "x" * 32,
            AUTH_RATE_LIMIT_HMAC_KEY=prod_hmac_key,
            AUTH_COOKIE_SECURE=True,
        )

    with pytest.raises(ValidationError, match="AUTH_RATE_LIMIT_HMAC_KEY is required"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="https://app.example.com",
            JWT_SIGNING_KEY=prod_key,
            AUTH_COOKIE_SECURE=True,
        )

    with pytest.raises(ValidationError, match="placeholder value in production"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="https://app.example.com",
            JWT_SIGNING_KEY=prod_key,
            AUTH_RATE_LIMIT_HMAC_KEY="change_me_" + "h" * 32,
            AUTH_COOKIE_SECURE=True,
        )

    with pytest.raises(ValidationError, match="AUTH_COOKIE_SECURE must be true"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="https://app.example.com",
            JWT_SIGNING_KEY=prod_key,
            AUTH_RATE_LIMIT_HMAC_KEY=prod_hmac_key,
            AUTH_COOKIE_SECURE=False,
        )

    with pytest.raises(ValidationError, match="https:// in production"):
        Settings(
            _env_file=None,
            APP_ENV="production",
            API_CORS_ORIGINS="http://app.example.com",
            JWT_SIGNING_KEY=prod_key,
            AUTH_RATE_LIMIT_HMAC_KEY=prod_hmac_key,
            AUTH_COOKIE_SECURE=True,
        )


def test_settings_reject_invalid_trace_header() -> None:
    with pytest.raises(ValidationError, match="TRACE_ID_HEADER"):
        Settings(_env_file=None, TRACE_ID_HEADER="Bad Header:Name")


def test_settings_normalize_log_level_case() -> None:
    settings = Settings(_env_file=None, LOG_LEVEL="debug")
    assert settings.log_level == "DEBUG"
