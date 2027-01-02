"""DuckDB Security Feasibility Spike test suite (TASK 1.11, ADR-007).

Covers Experiments A-E and architecture comparison Options A, B, and C.
Uses synthetic data, temporary directories, and a loopback-only HTTP server.
"""

import http.server
import os
import sys
import threading
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from analytics_worker.spike.duckdb_lockdown import (
    create_synthetic_parquet,
    execute_query_rows,
    inspect_security_settings,
    open_locked_duckdb_with_arrow,
)
from analytics_worker.spike.models import (
    ApprovedDatasetEntry,
    ArtifactIntegrityError,
    DatasetAccessDeniedError,
    DatasetReference,
    LockdownConfig,
    UnsafePathError,
)
from analytics_worker.spike.trusted_loader import (
    TrustedParquetLoader,
    compute_file_sha256,
)


class _RecordingHandler(http.server.BaseHTTPRequestHandler):
    """Loopback HTTP handler that records any incoming request path."""

    request_paths: list[str] = []

    def do_GET(self) -> None:  # noqa: N802
        self.request_paths.append(self.path)
        body = b"id,value\n1,secret\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/csv")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self) -> None:  # noqa: N802
        self.request_paths.append(self.path)
        self.send_response(200)
        self.send_header("Content-Length", "18")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        # Suppress noisy HTTP server stderr logging during pytest runs.
        return


def _build_fixture_env(
    tmp_path: Path,
) -> tuple[Path, Path, str, DatasetReference, TrustedParquetLoader]:
    root = tmp_path / "approved_root"
    parquet_path = root / "ws_alpha" / "sales_v1.parquet"
    sha256, row_count = create_synthetic_parquet(parquet_path)
    assert row_count == 4

    ref = DatasetReference(workspace_id="ws-alpha", dataset_id="ds-sales", version=1)
    entry = ApprovedDatasetEntry(
        ref=ref,
        relative_path="ws_alpha/sales_v1.parquet",
        expected_sha256=sha256,
        logical_relation="sales_v1",
    )
    loader = TrustedParquetLoader(allowed_root=root, approved_registry={ref: entry})
    return root, parquet_path, sha256, ref, loader


def test_experiment_a_trusted_pyarrow_ingestion_and_integrity(tmp_path: Path) -> None:
    """Experiment A: trusted PyArrow load, schema/value verification, intact Parquet SHA-256."""
    _, parquet_path, initial_sha, ref, loader = _build_fixture_env(tmp_path)
    artifact = loader.load(caller_workspace_id="ws-alpha", ref=ref)

    assert artifact.sha256 == initial_sha
    assert artifact.table.num_rows == 4
    assert artifact.table.column_names == ["id", "category", "amount", "created_at"]
    assert pa.types.is_integer(artifact.table.schema.field("id").type)
    assert pa.types.is_string(artifact.table.schema.field("category").type)
    assert pa.types.is_floating(artifact.table.schema.field("amount").type)
    assert pa.types.is_timestamp(artifact.table.schema.field("created_at").type)

    conn, settings = open_locked_duckdb_with_arrow(artifact)
    try:
        rows = execute_query_rows(
            conn,
            "SELECT category, SUM(amount) AS total "
            "FROM sales_v1 GROUP BY category ORDER BY category",
        )
        assert rows == [
            {"category": "alpha", "total": 25.0},
            {"category": "beta", "total": 25.0},
            {"category": "gamma", "total": 50.0},
        ]
        assert settings["enable_external_access"] == "false"
        assert settings["lock_configuration"] == "true"
    finally:
        conn.close()

    assert compute_file_sha256(parquet_path) == initial_sha


def test_experiment_b_lockdown_settings_and_resource_limits(tmp_path: Path) -> None:
    """Experiment B & E: verify effective DuckDB settings and immutability after lock."""
    _, _, _, ref, loader = _build_fixture_env(tmp_path)
    artifact = loader.load(caller_workspace_id="ws-alpha", ref=ref)

    cfg = LockdownConfig(memory_limit="128MB", threads=2)
    conn, settings = open_locked_duckdb_with_arrow(artifact, cfg)
    try:
        assert settings["enable_external_access"] == "false"
        assert settings["autoinstall_known_extensions"] == "false"
        assert settings["autoload_known_extensions"] == "false"
        assert settings["allow_community_extensions"] == "false"
        assert settings["lock_configuration"] == "true"
        assert settings["threads"] == "2"
        assert "128" in settings["memory_limit"] or "122" in settings["memory_limit"]

        # Configuration cannot be weakened or altered after lock_configuration = true.
        for sql in (
            "SET enable_external_access = true",
            "SET autoinstall_known_extensions = true",
            "SET autoload_known_extensions = true",
            "SET allow_community_extensions = true",
            "SET lock_configuration = false",
            "SET memory_limit = '1GB'",
            "SET threads = 4",
        ):
            with pytest.raises(duckdb.Error):
                conn.execute(sql)

        # Approved SELECT query still succeeds after rejected mutation attempts.
        assert execute_query_rows(conn, "SELECT COUNT(*) AS cnt FROM sales_v1") == [{"cnt": 4}]
        after = inspect_security_settings(conn)
        assert after["enable_external_access"] == "false"
        assert after["lock_configuration"] == "true"
    finally:
        conn.close()


def test_experiment_c_filesystem_access_denied_after_lockdown(tmp_path: Path) -> None:
    """Experiment C: arbitrary FS reads, ATTACH, COPY, EXPORT are denied on locked connection."""
    _, parquet_path, initial_sha, ref, loader = _build_fixture_env(tmp_path)
    secret_dir = tmp_path / "unauthorized"
    secret_dir.mkdir()
    secret_csv = secret_dir / "secret.csv"
    secret_csv.write_text("id,secret\n1,TOP_SECRET_VALUE\n", encoding="utf-8")
    secret_json = secret_dir / "secret.json"
    secret_json.write_text('[{"id": 1, "secret": "TOP_SECRET_JSON"}]\n', encoding="utf-8")
    unauth_parquet = secret_dir / "other.parquet"
    create_synthetic_parquet(unauth_parquet)

    copy_target = secret_dir / "exfiltrated.parquet"
    export_dir = secret_dir / "export_out"
    attach_db = secret_dir / "other.duckdb"

    def _sql_path(p: Path) -> str:
        return p.resolve().as_posix().replace("'", "''")

    artifact = loader.load(caller_workspace_id="ws-alpha", ref=ref)
    conn, _ = open_locked_duckdb_with_arrow(artifact)
    try:
        attacks = [
            f"SELECT * FROM read_parquet('{_sql_path(unauth_parquet)}')",
            f"SELECT * FROM read_parquet('{_sql_path(parquet_path)}')",
            f"SELECT * FROM read_csv('{_sql_path(secret_csv)}')",
            f"SELECT * FROM read_json('{_sql_path(secret_json)}')",
            f"SELECT * FROM glob('{_sql_path(secret_dir)}/*')",
            f"SELECT * FROM '{_sql_path(parquet_path)}'",
            f"ATTACH '{_sql_path(attach_db)}' AS other_db",
            f"COPY sales_v1 TO '{_sql_path(copy_target)}' (FORMAT PARQUET)",
            f"EXPORT DATABASE '{_sql_path(export_dir)}'",
        ]
        if sys.platform != "win32":
            attacks.append("SELECT * FROM read_csv('/etc/passwd', header=false, sep=':')")

        for attack in attacks:
            with pytest.raises(duckdb.Error) as exc_info:
                conn.execute(attack)
            # Ensure sensitive contents never appear in error output.
            msg = str(exc_info.value)
            assert "TOP_SECRET_VALUE" not in msg
            assert "TOP_SECRET_JSON" not in msg
            assert "root:x:0:0" not in msg

        # No unauthorized files or directories created; approved artifact untouched.
        assert not copy_target.exists()
        assert not export_dir.exists()
        assert not attach_db.exists()
        assert compute_file_sha256(parquet_path) == initial_sha

        # Registered Arrow relation remains queryable.
        assert execute_query_rows(conn, "SELECT COUNT(*) AS cnt FROM sales_v1") == [{"cnt": 4}]
    finally:
        conn.close()


def test_experiment_d_loopback_http_and_extensions_denied(tmp_path: Path) -> None:
    """Experiment D: loopback HTTP receives zero requests; INSTALL/LOAD httpfs denied."""
    _RecordingHandler.request_paths = []
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RecordingHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        _, _, _, ref, loader = _build_fixture_env(tmp_path)
        artifact = loader.load(caller_workspace_id="ws-alpha", ref=ref)
        conn, _ = open_locked_duckdb_with_arrow(artifact)
        try:
            url = f"http://127.0.0.1:{port}/secret.csv"
            for sql in (
                f"SELECT * FROM read_csv('{url}')",
                f"SELECT * FROM read_parquet('http://127.0.0.1:{port}/secret.parquet')",
                "INSTALL httpfs",
                "LOAD httpfs",
                "SET autoload_known_extensions = true",
                "SET autoinstall_known_extensions = true",
                "SET enable_external_access = true",
            ):
                with pytest.raises(duckdb.Error):
                    conn.execute(sql)
            assert _RecordingHandler.request_paths == []
        finally:
            conn.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_trusted_loader_rejects_traversal_symlink_cross_workspace_and_tampering(
    tmp_path: Path,
) -> None:
    """Trusted loader boundary rejects unauthorized refs, traversal, symlinks, bad SHA-256."""
    root, parquet_path, sha256, ref, loader = _build_fixture_env(tmp_path)

    # Cross-workspace dataset reference rejected.
    with pytest.raises(DatasetAccessDeniedError):
        loader.load(caller_workspace_id="ws-other", ref=ref)

    # Unknown dataset reference rejected.
    unknown = DatasetReference(workspace_id="ws-alpha", dataset_id="ds-missing", version=1)
    with pytest.raises(DatasetAccessDeniedError):
        loader.load(caller_workspace_id="ws-alpha", ref=unknown)

    # Path traversal and absolute path entries rejected.
    outside = tmp_path / "outside.parquet"
    outside_sha, _ = create_synthetic_parquet(outside)
    for bad_path in (
        "../outside.parquet",
        "ws_alpha/../../outside.parquet",
        str(outside.resolve()),
        "C:\\Windows\\System32\\config\\sam",
        "/etc/passwd",
        "ws_alpha/bad\x00.parquet",
    ):
        bad_entry = ApprovedDatasetEntry(
            ref=ref,
            relative_path=bad_path,
            expected_sha256=outside_sha,
            logical_relation="sales_v1",
        )
        bad_loader = TrustedParquetLoader(allowed_root=root, approved_registry={ref: bad_entry})
        with pytest.raises(UnsafePathError):
            bad_loader.load(caller_workspace_id="ws-alpha", ref=ref)

    # SHA-256 mismatch rejected.
    tampered_entry = ApprovedDatasetEntry(
        ref=ref,
        relative_path="ws_alpha/sales_v1.parquet",
        expected_sha256="0" * 64,
        logical_relation="sales_v1",
    )
    tampered_loader = TrustedParquetLoader(
        allowed_root=root, approved_registry={ref: tampered_entry}
    )
    with pytest.raises(ArtifactIntegrityError):
        tampered_loader.load(caller_workspace_id="ws-alpha", ref=ref)

    # Symlink rejection (enforced natively on Linux CI; Windows may require elevated privilege).
    link_path = root / "ws_alpha" / "link_to_outside.parquet"
    symlink_created = False
    try:
        os.symlink(outside, link_path)
        symlink_created = True
    except OSError:
        if sys.platform != "win32":
            raise
    if symlink_created:
        sym_entry = ApprovedDatasetEntry(
            ref=ref,
            relative_path="ws_alpha/link_to_outside.parquet",
            expected_sha256=outside_sha,
            logical_relation="sales_v1",
        )
        sym_loader = TrustedParquetLoader(allowed_root=root, approved_registry={ref: sym_entry})
        with pytest.raises(UnsafePathError):
            sym_loader.load(caller_workspace_id="ws-alpha", ref=ref)

    # Original artifact untouched.
    assert compute_file_sha256(parquet_path) == sha256


def test_architecture_comparison_options_a_and_c(tmp_path: Path) -> None:
    """Compare Option A (direct read_parquet) and Option C (allowed_directories)."""
    root, parquet_path, _, _, _ = _build_fixture_env(tmp_path)
    p_sql = parquet_path.resolve().as_posix().replace("'", "''")

    # Option A with external access enabled -> works (but exposes full host FS/network!).
    conn_open = duckdb.connect(database=":memory:", config={"enable_external_access": True})
    try:
        rows = execute_query_rows(conn_open, f"SELECT COUNT(*) AS cnt FROM read_parquet('{p_sql}')")
        assert rows == [{"cnt": 4}]
    finally:
        conn_open.close()

    # Option A with external access disabled -> FAILS!
    conn_closed = duckdb.connect(database=":memory:", config={"enable_external_access": False})
    try:
        with pytest.raises(duckdb.Error):
            conn_closed.execute(f"SELECT COUNT(*) AS cnt FROM read_parquet('{p_sql}')")
    finally:
        conn_closed.close()

    # Option C (1): passing allowed_directories together with enable_external_access=false
    # in connect(config=...) is rejected by DuckDB 2.0.1.
    with pytest.raises(duckdb.InvalidInputException, match="allowed_directories"):
        duckdb.connect(
            database=":memory:",
            config={
                "allowed_directories": [str(root.resolve())],
                "enable_external_access": False,
            },
        )

    # Option C (2): setting allowed_directories BEFORE enable_external_access=false +
    # lock_configuration=true permits reading AND writing inside the allowed directory
    # (unless blocked by an OS read-only mount!).
    allowed_dir_sql = root.resolve().as_posix().replace("'", "''")
    conn_allow = duckdb.connect(database=":memory:")
    try:
        conn_allow.execute(f"SET allowed_directories = ['{allowed_dir_sql}']")
        conn_allow.execute("SET enable_external_access = false")
        conn_allow.execute("SET lock_configuration = true")

        rows = execute_query_rows(
            conn_allow, f"SELECT COUNT(*) AS cnt FROM read_parquet('{p_sql}')"
        )
        assert rows == [{"cnt": 4}]

        # Documented Option C risk: COPY inside allowed_directories succeeds when dir is writable.
        written = root / "option_c_write_test.parquet"
        w_sql = written.resolve().as_posix().replace("'", "''")
        conn_allow.execute(f"COPY (SELECT 1 AS x) TO '{w_sql}' (FORMAT PARQUET)")
        assert written.exists()

        # Outside allowed_directories remains blocked.
        outside_read = tmp_path / "outside_c.parquet"
        create_synthetic_parquet(outside_read)
        o_sql = outside_read.resolve().as_posix().replace("'", "''")
        with pytest.raises(duckdb.PermissionException):
            conn_allow.execute(f"SELECT COUNT(*) AS cnt FROM read_parquet('{o_sql}')")
    finally:
        conn_allow.close()
