"""Security, error-sanitization, and strict import-boundary tests (TASK 2.3)."""

import ast
import io
from pathlib import Path

import pytest

from tabular_processing import (
    CsvProcessingOptions,
    CsvTypeMismatchError,
    ProcessingErrorCode,
    ProcessingLimits,
    process_csv_to_parquet,
)

FORBIDDEN_IMPORT_ROOTS = {
    "autonomous_data_analyst",
    "fastapi",
    "starlette",
    "sqlalchemy",
    "psycopg",
    "redis",
    "taskiq",
    "jwt",
    "argon2",
    "duckdb",
    "openai",
    "anthropic",
    "google",
    "httpx",
}


def test_strict_import_boundary() -> None:
    """Ensure packages/tabular_processing/src imports zero forbidden app/infra modules."""
    src_root = Path(__file__).resolve().parents[2] / "src"
    py_files = sorted(src_root.rglob("*.py"))
    assert py_files
    for path in py_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in FORBIDDEN_IMPORT_ROOTS, (
                        f"{path}: forbidden import {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root not in FORBIDDEN_IMPORT_ROOTS, f"{path}: forbidden import {node.module}"


def test_no_raw_values_or_paths_leak_in_error_messages() -> None:
    secret_value = "TOP_SECRET_SSN_123_45_6789"
    csv_bytes = f"id,amount\n1,10\n2,20\n3,{secret_value}\n".encode()
    sink = io.BytesIO()
    with pytest.raises(CsvTypeMismatchError) as exc_info:
        process_csv_to_parquet(
            io.BytesIO(csv_bytes),
            sink,
            options=CsvProcessingOptions(column_types={"amount": "int64"}),
            limits=ProcessingLimits(csv_inference_block_bytes=16_384),
        )
    err = exc_info.value
    assert err.code is ProcessingErrorCode.CSV_TYPE_MISMATCH
    assert secret_value not in str(err)
    assert "Traceback" not in str(err)
    assert "C:\\" not in str(err)
    assert "/home/" not in str(err)
