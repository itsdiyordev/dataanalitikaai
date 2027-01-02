"""Unit tests for upload validation, filename security, MIME, and fingerprinting (TASK 2.2)."""

from uuid import uuid4

import pytest

from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat
from autonomous_data_analyst.modules.datasets.errors import (
    EmptyUploadFileError,
    InvalidFileContentError,
    InvalidIdempotencyKeyError,
    InvalidUploadFilenameError,
    MimeTypeMismatchError,
    UnsupportedFileFormatError,
)
from autonomous_data_analyst.modules.datasets.upload_validation import (
    compute_upload_request_fingerprint,
    safe_filename_for_log,
    sanitize_and_classify_filename,
    validate_csv_prefix,
    validate_declared_mime,
    validate_idempotency_key,
    validate_parquet_eof,
    validate_parquet_prefix,
)


def test_filename_sanitization_accepts_safe_supported_names() -> None:
    name, fmt = sanitize_and_classify_filename("sales_2027.csv")
    assert name == "sales_2027.csv"
    assert fmt is DatasetFileFormat.CSV

    name2, fmt2 = sanitize_and_classify_filename("Metrics.PARQUET")
    assert name2 == "Metrics.PARQUET"
    assert fmt2 is DatasetFileFormat.PARQUET

    assert "<redacted" in safe_filename_for_log("secret_customer_data.csv")
    assert "secret_customer_data" not in safe_filename_for_log("secret_customer_data.csv")


@pytest.mark.parametrize(
    "bad_name",
    [
        None,
        "",
        "   ",
        "../evil.csv",
        "dir/evil.csv",
        "dir\\evil.csv",
        "C:\\evil.csv",
        "/etc/passwd.csv",
        "evil\x00.csv",
        "evil\n.csv",
        "a" * 252 + ".csv",
    ],
)
def test_filename_sanitization_rejects_malicious_names(bad_name: str | None) -> None:
    with pytest.raises(InvalidUploadFilenameError):
        sanitize_and_classify_filename(bad_name)


@pytest.mark.parametrize(
    "bad_ext",
    [
        "workbook.xlsx",
        "macro.xlsm",
        "legacy.xls",
        "data.json",
        "script.py",
        "noextension",
        ".csv",
    ],
)
def test_filename_rejects_xlsx_and_unsupported_extensions(bad_ext: str) -> None:
    with pytest.raises(UnsupportedFileFormatError):
        sanitize_and_classify_filename(bad_ext)


def test_mime_validation_allows_generic_and_rejects_mismatch() -> None:
    assert validate_declared_mime("text/csv; charset=utf-8", DatasetFileFormat.CSV) == "text/csv"
    assert validate_declared_mime("application/octet-stream", DatasetFileFormat.CSV) == (
        "application/octet-stream"
    )
    assert validate_declared_mime(None, DatasetFileFormat.PARQUET) == "application/octet-stream"
    assert (
        validate_declared_mime("application/vnd.apache.parquet", DatasetFileFormat.PARQUET)
        == "application/vnd.apache.parquet"
    )

    with pytest.raises(MimeTypeMismatchError):
        validate_declared_mime("image/png", DatasetFileFormat.CSV)
    with pytest.raises(MimeTypeMismatchError):
        validate_declared_mime(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            DatasetFileFormat.CSV,
        )
    with pytest.raises(MimeTypeMismatchError):
        validate_declared_mime("text/csv", DatasetFileFormat.PARQUET)


def test_csv_prefix_validation() -> None:
    validate_csv_prefix(b"id,name\n1,alice\n")
    validate_csv_prefix(b"\xef\xbb\xbfid,name\n1,alice\n")
    validate_csv_prefix(b"\xff\xfe" + "id,name\n".encode("utf-16-le"))
    # Valid non-UTF-8 single-byte CSV (e.g. cp1251 Cyrillic bytes).
    validate_csv_prefix("id,имя\n1,тест\n".encode("cp1251"))

    with pytest.raises(EmptyUploadFileError):
        validate_csv_prefix(b"")
    with pytest.raises(EmptyUploadFileError):
        validate_csv_prefix(b"\xef\xbb\xbf")
    for binary in (
        b"PAR1xxxxPAR1",
        b"PK\x03\x04xlsx_zip",
        b"%PDF-1.7",
        b"id,val\x00\x00binary",
        bytes(range(0, 20)) * 5,
    ):
        with pytest.raises(InvalidFileContentError):
            validate_csv_prefix(binary)


def test_parquet_signature_validation() -> None:
    valid = b"PAR1" + b"\x00" * 16 + b"PAR1"
    validate_parquet_prefix(valid)
    validate_parquet_eof(prefix=valid, tail=valid[-8:], total_bytes=len(valid))

    with pytest.raises(EmptyUploadFileError):
        validate_parquet_eof(prefix=b"", tail=b"", total_bytes=0)
    with pytest.raises(InvalidFileContentError):
        validate_parquet_prefix(b"NOTP")
    with pytest.raises(InvalidFileContentError):
        validate_parquet_eof(prefix=b"PAR1xxxx", tail=b"PAR1xxxx", total_bytes=8)
    with pytest.raises(InvalidFileContentError):
        validate_parquet_eof(prefix=b"PAR1" + b"x" * 20, tail=b"xxxxBAD!", total_bytes=24)


def test_idempotency_key_and_fingerprint() -> None:
    assert validate_idempotency_key(None) is None
    assert validate_idempotency_key("upload-key-12345") == "upload-key-12345"
    for bad in ("", "short", "bad key spaces", "bad/slash"):
        with pytest.raises(InvalidIdempotencyKeyError):
            validate_idempotency_key(bad)

    ds_id = uuid4()
    fp1 = compute_upload_request_fingerprint(
        operation_type="create_version",
        target_dataset_id=ds_id,
        name=None,
        description=None,
        tags=None,
        original_filename="a.csv",
        file_format=DatasetFileFormat.CSV,
        file_size_bytes=10,
        file_sha256="a" * 64,
    )
    fp2 = compute_upload_request_fingerprint(
        operation_type="create_version",
        target_dataset_id=ds_id,
        name=None,
        description=None,
        tags=None,
        original_filename="b.csv",
        file_format=DatasetFileFormat.CSV,
        file_size_bytes=10,
        file_sha256="a" * 64,
    )
    assert len(fp1) == 64
    assert fp1 != fp2


def test_lease_renewal_cross_field_validation() -> None:
    """Round 3 P2: reject renewal intervals that cannot fire safely before TTL expiry."""
    from pydantic import ValidationError

    from autonomous_data_analyst.bootstrap.config import AppEnv, Settings

    # TTL=30s with renewal interval=300s MUST be rejected.
    with pytest.raises(ValidationError, match="UPLOAD_LEASE_RENEW_INTERVAL_SECONDS"):
        Settings(
            _env_file=None,
            APP_ENV=AppEnv.TEST,
            UPLOAD_IDEMPOTENCY_STALE_SECONDS=30,
            UPLOAD_LEASE_RENEW_INTERVAL_SECONDS=300.0,
        )

    # TTL=30s with renewal interval=16s (> TTL/2) MUST be rejected.
    with pytest.raises(ValidationError, match="UPLOAD_LEASE_RENEW_INTERVAL_SECONDS"):
        Settings(
            _env_file=None,
            APP_ENV=AppEnv.TEST,
            UPLOAD_IDEMPOTENCY_STALE_SECONDS=30,
            UPLOAD_LEASE_RENEW_INTERVAL_SECONDS=16.0,
        )

    # Valid minimum TTL=30s with safe renewal interval=15s (<= TTL/2) MUST be accepted.
    ok = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        UPLOAD_IDEMPOTENCY_STALE_SECONDS=30,
        UPLOAD_LEASE_RENEW_INTERVAL_SECONDS=15.0,
    )
    assert ok.upload_idempotency_stale_seconds == 30
    assert ok.upload_lease_renew_interval_seconds == 15.0

    # Safe default None remains accepted.
    default_s = Settings(_env_file=None, APP_ENV=AppEnv.TEST)
    assert default_s.upload_lease_renew_interval_seconds is None
