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
    assert scripts.get_heads() == ["0011_dataset_ingestion_pipeline"]
    assert len(list(scripts.walk_revisions())) == 11
    metadata = get_target_metadata()
    assert metadata is Base.metadata
    assert {
        "outbox_events",
        "users",
        "refresh_token_families",
        "refresh_tokens",
        "workspaces",
        "workspace_memberships",
        "audit_events",
        "datasets",
        "dataset_versions",
        "upload_idempotency_keys",
    }.issubset(metadata.tables.keys())
    audit_table = metadata.tables["audit_events"]
    assert len(audit_table.foreign_key_constraints) == 0
    assert {c.name for c in audit_table.constraints if c.name} >= {
        "uq_audit_events_scope_position",
        "ck_audit_events_status_allowlist",
        "ck_audit_events_chain_position_positive",
        "ck_audit_events_chain_scope_matches_workspace",
    }
    ds_fk_names = {fk.name for fk in metadata.tables["datasets"].foreign_key_constraints}
    assert "fk_datasets_current_version_scope" in ds_fk_names
    dsv_fk_names = {fk.name for fk in metadata.tables["dataset_versions"].foreign_key_constraints}
    assert {
        "fk_dataset_versions_dataset_workspace",
        "fk_dataset_versions_parent_scope",
    }.issubset(dsv_fk_names)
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
