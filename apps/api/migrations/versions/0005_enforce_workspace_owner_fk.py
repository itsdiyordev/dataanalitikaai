"""Enforce personal workspace owner membership integrity via composite FK.

Revision ID: 0005_enforce_workspace_owner_fk
Revises: 0004_workspaces_and_memberships
Create Date: 2027-01-02 09:45:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005_enforce_workspace_owner_fk"
down_revision: str | None = "0004_workspaces_and_memberships"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

COMPOSITE_FK_NAME = "fk_workspace_memberships_workspace_owner"
LEGACY_WORKSPACE_FK_NAME = "fk_workspace_memberships_workspace_id_workspaces"
LEGACY_USER_FK_NAME = "fk_workspace_memberships_user_id_users"


def upgrade() -> None:
    """Validate existing rows and replace individual FKs with the composite owner FK."""
    # Fail explicitly without rewriting or deleting any inconsistent historical rows.
    check_sql = (
        "DO $$\n"
        "DECLARE\n"
        "    v_invalid_count bigint;\n"
        "BEGIN\n"
        "    SELECT count(*)\n"
        "      INTO v_invalid_count\n"
        "      FROM public.workspace_memberships AS m\n"
        "      LEFT JOIN public.workspaces AS w\n"
        "        ON w.id = m.workspace_id\n"
        "       AND w.owner_user_id = m.user_id\n"
        "     WHERE w.id IS NULL;\n"
        "\n"
        "    IF v_invalid_count > 0 THEN\n"
        "        RAISE EXCEPTION "
        "'Cannot apply fk_workspace_memberships_workspace_owner: % "
        "inconsistent workspace_memberships row(s) do not match "
        "workspaces(id, owner_user_id)', "
        "v_invalid_count "
        "USING ERRCODE = 'integrity_constraint_violation';\n"
        "    END IF;\n"
        "END $$;"
    )
    op.execute(sa.text(check_sql))

    op.create_foreign_key(
        COMPOSITE_FK_NAME,
        source_table="workspace_memberships",
        referent_table="workspaces",
        local_cols=["workspace_id", "user_id"],
        remote_cols=["id", "owner_user_id"],
        ondelete="CASCADE",
    )
    op.drop_constraint(
        LEGACY_WORKSPACE_FK_NAME,
        table_name="workspace_memberships",
        type_="foreignkey",
    )
    op.drop_constraint(
        LEGACY_USER_FK_NAME,
        table_name="workspace_memberships",
        type_="foreignkey",
    )


def downgrade() -> None:
    """Restore revision 0004 individual FKs and drop the composite owner FK."""
    op.create_foreign_key(
        LEGACY_WORKSPACE_FK_NAME,
        source_table="workspace_memberships",
        referent_table="workspaces",
        local_cols=["workspace_id"],
        remote_cols=["id"],
        ondelete="CASCADE",
    )
    op.create_foreign_key(
        LEGACY_USER_FK_NAME,
        source_table="workspace_memberships",
        referent_table="users",
        local_cols=["user_id"],
        remote_cols=["id"],
        ondelete="CASCADE",
    )
    op.drop_constraint(
        COMPOSITE_FK_NAME,
        table_name="workspace_memberships",
        type_="foreignkey",
    )
