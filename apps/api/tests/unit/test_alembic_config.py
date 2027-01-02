"""Alembic configuration and metadata discovery tests."""

from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

from autonomous_data_analyst.infrastructure.database import Base, get_target_metadata

API_ROOT = Path(__file__).resolve().parents[2]


def _make_alembic_config() -> Config:
    return Config(str(API_ROOT / "alembic.ini"))


def test_alembic_ini_has_no_hardcoded_credentials() -> None:
    raw = (API_ROOT / "alembic.ini").read_text(encoding="utf-8")
    assert "sqlalchemy.url" not in raw
    assert "postgresql://" not in raw
    assert "postgresql+psycopg://" not in raw


def test_alembic_metadata_and_outbox_revision_load_cleanly(
    capsys: object,
) -> None:
    _ = capsys
    cfg = _make_alembic_config()
    scripts = ScriptDirectory.from_config(cfg)
    assert scripts.get_heads() == ["0005_enforce_workspace_owner_fk"]
    assert len(list(scripts.walk_revisions())) == 5
    metadata = get_target_metadata()
    assert metadata is Base.metadata
    assert {
        "outbox_events",
        "users",
        "refresh_token_families",
        "refresh_tokens",
        "workspaces",
        "workspace_memberships",
    }.issubset(metadata.tables.keys())
    membership_fks = {
        fk.name: (
            [el.parent.name for el in fk.elements],
            [el.target_fullname for el in fk.elements],
            fk.ondelete,
        )
        for fk in metadata.tables["workspace_memberships"].foreign_key_constraints
    }
    assert membership_fks == {
        "fk_workspace_memberships_workspace_owner": (
            ["workspace_id", "user_id"],
            ["workspaces.id", "workspaces.owner_user_id"],
            "CASCADE",
        )
    }
    command.heads(cfg)
    command.history(cfg)
