"""Ephemeral DuckDB lockdown, Arrow registration, and configuration inspection (TASK 1.11)."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from analytics_worker.spike.models import LoadedParquetArtifact, LockdownConfig
from analytics_worker.spike.trusted_loader import compute_file_sha256

INSPECTED_SETTING_NAMES: tuple[str, ...] = (
    "enable_external_access",
    "autoinstall_known_extensions",
    "autoload_known_extensions",
    "allow_community_extensions",
    "lock_configuration",
    "memory_limit",
    "threads",
)


def create_synthetic_parquet(output_path: Path) -> tuple[str, int]:
    """Create a deterministic synthetic Parquet artifact (no real user data)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rows = {
        "id": [1, 2, 3, 4],
        "category": ["alpha", "beta", "alpha", "gamma"],
        "amount": [10.5, 25.0, 14.5, 50.0],
        "created_at": [
            datetime(2027, 1, 1, 10, 0, 0, tzinfo=UTC),
            datetime(2027, 1, 1, 11, 0, 0, tzinfo=UTC),
            datetime(2027, 1, 2, 9, 30, 0, tzinfo=UTC),
            datetime(2027, 1, 2, 12, 0, 0, tzinfo=UTC),
        ],
    }
    table = pa.table(rows)
    pq.write_table(table, output_path)
    return compute_file_sha256(output_path), table.num_rows


def inspect_security_settings(conn: duckdb.DuckDBPyConnection) -> dict[str, str]:
    """Inspect effective values for security and resource DuckDB settings."""
    placeholders = ", ".join(f"'{name}'" for name in INSPECTED_SETTING_NAMES)
    rows = conn.execute(
        f"SELECT name, value FROM duckdb_settings() WHERE name IN ({placeholders}) ORDER BY name"
    ).fetchall()
    return {str(name): str(value) for name, value in rows}


def open_locked_duckdb_with_arrow(
    artifact: LoadedParquetArtifact,
    config: LockdownConfig | None = None,
) -> tuple[duckdb.DuckDBPyConnection, dict[str, str]]:
    """Open an ephemeral in-memory DuckDB connection locked down around a trusted Arrow table.

    Initialization sequence (Experiment B):
        1. Open ``:memory:`` with external access, extension autoload/autoinstall,
           and community extensions disabled at connection initialization time,
           plus explicit ``memory_limit`` and ``threads``.
        2. Register the host-loaded PyArrow table under a controlled identifier.
        3. Enable ``lock_configuration = true`` BEFORE any analytical SQL executes.
        4. Return the connection alongside inspected effective settings.
    """
    cfg = config or LockdownConfig()
    init_config: dict[str, str | bool | int | float | list[str]] = {
        "enable_external_access": cfg.enable_external_access,
        "autoinstall_known_extensions": cfg.autoinstall_known_extensions,
        "autoload_known_extensions": cfg.autoload_known_extensions,
        "allow_community_extensions": cfg.allow_community_extensions,
        "memory_limit": cfg.memory_limit,
        "threads": cfg.threads,
    }
    conn = duckdb.connect(database=":memory:", config=init_config)
    try:
        conn.register(artifact.logical_relation, artifact.table)
        if cfg.lock_configuration:
            conn.execute("SET lock_configuration = true")
        settings = inspect_security_settings(conn)
        return conn, settings
    except Exception:
        conn.close()
        raise


def execute_query_rows(conn: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    """Execute a query on ``conn`` and return column-keyed row dictionaries."""
    cursor = conn.execute(sql)
    description = cursor.description
    if description is None:
        return []
    columns = [str(col[0]) for col in description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
