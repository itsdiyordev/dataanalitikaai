"""Unit tests for SQLAlchemy/Psycopg configuration, engine factory, and secret redaction."""

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.infrastructure.database import (
    Base,
    DatabaseManager,
    create_database_engine,
    get_target_metadata,
    redact_database_url,
)
from autonomous_data_analyst.infrastructure.database.base import NAMING_CONVENTION


def test_database_settings_accept_psycopg_url_and_hide_secret() -> None:
    settings = Settings(
        _env_file=None,
        DATABASE_URL="postgresql+psycopg://app_user:super_secret_pw@127.0.0.1:5432/test_db",
        DB_POOL_SIZE=4,
        DB_MAX_OVERFLOW=2,
        DB_POOL_TIMEOUT=15.0,
        DB_POOL_RECYCLE=900,
        DB_POOL_PRE_PING=True,
    )
    assert settings.database_url is not None
    assert "super_secret_pw" not in repr(settings)
    assert "super_secret_pw" not in str(settings)
    assert settings.db_pool_size == 4
    assert settings.db_max_overflow == 2


@pytest.mark.parametrize(
    "bad_url",
    [
        "sqlite+aiosqlite:///test.db",
        "postgresql://user:pw@127.0.0.1:5432/db",
        "postgresql+asyncpg://user:pw@127.0.0.1:5432/db",
        "postgresql+psycopg2://user:pw@127.0.0.1:5432/db",
        "not-a-valid-url",
        "postgresql+psycopg:///no_host_db",
    ],
)
def test_database_settings_reject_invalid_urls(bad_url: str) -> None:
    with pytest.raises(ValidationError, match="DATABASE_URL"):
        Settings(_env_file=None, DATABASE_URL=bad_url)


def test_redact_database_url_masks_password() -> None:
    redacted = redact_database_url(
        "postgresql+psycopg://app_user:very_secret_123@db.internal:5432/prod_db"
    )
    assert "very_secret_123" not in redacted
    assert "app_user" in redacted
    assert "db.internal" in redacted
    assert redact_database_url("not::valid::url") == "<invalid-database-url>"


def test_engine_factory_rejects_missing_database_url() -> None:
    settings = Settings(_env_file=None, DATABASE_URL=None)
    with pytest.raises(ValueError, match="not configured"):
        create_database_engine(settings)


def test_database_manager_configures_pool_and_metadata_convention() -> None:
    settings = Settings(
        _env_file=None,
        DATABASE_URL="postgresql+psycopg://u:p@127.0.0.1:5432/d",
        DB_POOL_SIZE=3,
        DB_MAX_OVERFLOW=1,
        DB_POOL_PRE_PING=True,
    )
    manager = DatabaseManager.from_settings(settings)
    assert manager.engine.url.drivername == "postgresql+psycopg"
    assert manager.engine.pool._pre_ping is True  # noqa: SLF001
    assert get_target_metadata() is Base.metadata
    assert set(NAMING_CONVENTION.keys()) == {"ix", "uq", "ck", "fk", "pk"}
