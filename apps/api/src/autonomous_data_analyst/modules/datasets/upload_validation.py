"""Upload validation: filename sanitization, format/MIME checks, bounded content inspection.

Important scope notes (TASK 2.2):
- Only CSV and Apache Parquet are accepted; XLSX is explicitly rejected while
  Owner Decision ``OD-008`` remains OPEN.
- Upload-level CSV validation proves only that a bounded prefix is plausibly
  text-based (no known binary signatures, no NUL/excess control bytes for
  non-UTF-16/32 inputs). Full encoding detection, delimiter detection, schema
  inference, and row parsing belong to subsequent Phase 2 tasks.
- Parquet validation checks minimum length (>= 12 bytes) and leading/trailing
  ``PAR1`` magic bytes without decompressing row groups.
"""

import hashlib
import json
import re
import unicodedata
from pathlib import PureWindowsPath
from uuid import UUID

from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat
from autonomous_data_analyst.modules.datasets.errors import (
    EmptyUploadFileError,
    InvalidFileContentError,
    InvalidIdempotencyKeyError,
    InvalidUploadFilenameError,
    MimeTypeMismatchError,
    UnsupportedFileFormatError,
)

MAX_FILENAME_LENGTH = 255
CSV_PREFIX_INSPECT_BYTES = 65_536
PARQUET_MAGIC = b"PAR1"
PARQUET_MIN_BYTES = 12

_IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{8,128}$")

_SUPPORTED_EXTENSIONS: dict[str, DatasetFileFormat] = {
    ".csv": DatasetFileFormat.CSV,
    ".parquet": DatasetFileFormat.PARQUET,
}
_REJECTED_XLSX_EXTENSIONS = frozenset({".xlsx", ".xlsm", ".xls"})

_GENERIC_MIMES = frozenset({"", "application/octet-stream"})
_FORMAT_ALLOWED_MIMES: dict[DatasetFileFormat, frozenset[str]] = {
    DatasetFileFormat.CSV: frozenset(
        {"text/csv", "application/csv", "text/plain"} | _GENERIC_MIMES
    ),
    DatasetFileFormat.PARQUET: frozenset(
        {"application/vnd.apache.parquet", "application/x-parquet", "application/parquet"}
        | _GENERIC_MIMES
    ),
}

_BINARY_SIGNATURES: tuple[bytes, ...] = (
    b"PAR1",
    b"PK\x03\x04",
    b"PK\x05\x06",
    b"PK\x07\x08",
    b"%PDF",
    b"\x1f\x8b",
    b"\x7fELF",
    b"MZ",
    b"\x89PNG\r\n\x1a\n",
    b"\xff\xd8\xff",
    b"GIF87a",
    b"GIF89a",
)

_UTF16_32_BOMS: tuple[bytes, ...] = (
    b"\xff\xfe\x00\x00",
    b"\x00\x00\xfe\xff",
    b"\xff\xfe",
    b"\xfe\xff",
)


def sanitize_and_classify_filename(raw_filename: str | None) -> tuple[str, DatasetFileFormat]:
    """Validate an untrusted client filename and resolve its expected supported format.

    Never returns a filesystem path or storage key — only a safe display basename
    strictly verified against traversal, separators, NUL/control chars, and extension.
    """
    if not raw_filename:
        raise InvalidUploadFilenameError("Filename is required.")

    if "\x00" in raw_filename or "/" in raw_filename or "\\" in raw_filename:
        raise InvalidUploadFilenameError("Filename must not contain path separators or NUL bytes.")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_filename):
        raise InvalidUploadFilenameError("Filename must not contain control characters.")

    normalized = unicodedata.normalize("NFC", raw_filename).strip()
    if not normalized or normalized in {".", ".."} or ".." in normalized:
        raise InvalidUploadFilenameError("Filename contains invalid traversal segments.")

    win = PureWindowsPath(normalized)
    if win.drive or win.is_absolute() or win.name != normalized:
        raise InvalidUploadFilenameError("Filename must be a plain basename.")
    if len(normalized) > MAX_FILENAME_LENGTH:
        raise InvalidUploadFilenameError(
            f"Filename exceeds maximum length of {MAX_FILENAME_LENGTH} characters."
        )

    dot_idx = normalized.rfind(".")
    if dot_idx <= 0 or dot_idx == len(normalized) - 1:
        raise UnsupportedFileFormatError(
            "Filename must include a supported extension (.csv or .parquet)."
        )
    ext = normalized[dot_idx:].lower()
    if ext in _REJECTED_XLSX_EXTENSIONS:
        raise UnsupportedFileFormatError(
            "XLSX/Excel uploads are not supported yet (OD-008 remains OPEN)."
        )
    fmt = _SUPPORTED_EXTENSIONS.get(ext)
    if fmt is None:
        raise UnsupportedFileFormatError(
            "Unsupported file extension. Only .csv and .parquet are supported."
        )
    return normalized, fmt


def safe_filename_for_log(raw_filename: str | None) -> str:
    """Return a heavily redacted placeholder for logs (never logs raw untrusted names)."""
    if not raw_filename:
        return "<missing>"
    return f"<redacted len={len(raw_filename)}>"


def normalize_content_type(raw_content_type: str | None) -> str:
    """Strip parameters (e.g. ``; charset=utf-8``) and lowercase client Content-Type."""
    if not raw_filename_check(raw_content_type):
        return ""
    assert raw_content_type is not None
    return raw_content_type.split(";", 1)[0].strip().lower()


def raw_filename_check(value: str | None) -> bool:
    return value is not None and bool(value.strip())


def validate_declared_mime(raw_content_type: str | None, expected_format: DatasetFileFormat) -> str:
    """Validate client-declared MIME type against the allowlist for ``expected_format``."""
    mime = normalize_content_type(raw_content_type)
    allowed = _FORMAT_ALLOWED_MIMES[expected_format]
    if mime not in allowed:
        raise MimeTypeMismatchError(
            f"Content-Type '{mime}' is not permitted for {expected_format.value} uploads."
        )
    return mime or "application/octet-stream"


def validate_parquet_prefix(prefix: bytes) -> None:
    """Verify leading ``PAR1`` magic as soon as at least 4 bytes have arrived."""
    if len(prefix) >= 4 and prefix[:4] != PARQUET_MAGIC:
        raise InvalidFileContentError("File does not start with a valid Parquet PAR1 header.")


def validate_parquet_eof(*, prefix: bytes, tail: bytes, total_bytes: int) -> None:
    """Verify minimum Parquet length and both leading and trailing ``PAR1`` magic bytes."""
    if total_bytes == 0:
        raise EmptyUploadFileError()
    if total_bytes < PARQUET_MIN_BYTES:
        raise InvalidFileContentError("Parquet file is truncated or too small.")
    if prefix[:4] != PARQUET_MAGIC:
        raise InvalidFileContentError("File does not start with a valid Parquet PAR1 header.")
    if tail[-4:] != PARQUET_MAGIC:
        raise InvalidFileContentError("File does not end with a valid Parquet PAR1 footer.")


def validate_csv_prefix(prefix: bytes) -> None:
    """Verify a bounded prefix is plausibly text-based CSV (not binary/Parquet/XLSX)."""
    if not prefix:
        raise EmptyUploadFileError()

    for sig in _BINARY_SIGNATURES:
        if prefix.startswith(sig):
            raise InvalidFileContentError(
                "Binary or non-CSV file content detected for a .csv upload."
            )

    # Recognized UTF-16/UTF-32 BOMs legitimately contain NUL bytes.
    if prefix.startswith(_UTF16_32_BOMS):
        return

    sample = prefix[3:] if prefix.startswith(b"\xef\xbb\xbf") else prefix
    if not sample:
        raise EmptyUploadFileError()
    if b"\x00" in sample:
        raise InvalidFileContentError("Binary NUL bytes detected in .csv upload.")

    control_count = sum(1 for b in sample if b < 0x09 or (0x0E <= b <= 0x1F))
    if control_count > 0 and (control_count / len(sample)) > 0.02:
        raise InvalidFileContentError("Excessive binary control bytes detected in .csv upload.")


def validate_idempotency_key(raw_key: str | None) -> str | None:
    """Validate optional ``Idempotency-Key`` header format."""
    if raw_key is None:
        return None
    cleaned = raw_key.strip()
    if not cleaned:
        raise InvalidIdempotencyKeyError("Idempotency-Key header must not be blank.")
    if not _IDEMPOTENCY_KEY_RE.fullmatch(cleaned):
        raise InvalidIdempotencyKeyError(
            "Idempotency-Key must be 8..128 chars matching [A-Za-z0-9._:-]."
        )
    return cleaned


def compute_pre_stream_fingerprint(
    *,
    operation_type: str,
    target_dataset_id: UUID | None,
    name: str | None,
    description: str | None,
    tags: list[str] | None,
    original_filename: str,
    file_format: DatasetFileFormat,
    declared_mime: str,
) -> str:
    """Compute Stage-1 canonical SHA-256 fingerprint known BEFORE streaming file bytes."""
    payload = {
        "declared_mime": declared_mime,
        "description": description,
        "file_format": file_format.value,
        "name": name,
        "operation_type": operation_type,
        "original_filename": original_filename,
        "stage": 1,
        "tags": tags if tags is not None else [],
        "target_dataset_id": str(target_dataset_id) if target_dataset_id is not None else None,
    }
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def compute_upload_request_fingerprint(
    *,
    operation_type: str,
    target_dataset_id: UUID | None,
    name: str | None,
    description: str | None,
    tags: list[str] | None,
    original_filename: str,
    file_format: DatasetFileFormat,
    file_size_bytes: int,
    file_sha256: str,
) -> str:
    """Compute Stage-2 canonical SHA-256 fingerprint including file checksum and size."""
    payload = {
        "description": description,
        "file_format": file_format.value,
        "file_sha256": file_sha256,
        "file_size_bytes": file_size_bytes,
        "name": name,
        "operation_type": operation_type,
        "original_filename": original_filename,
        "tags": tags if tags is not None else [],
        "target_dataset_id": str(target_dataset_id) if target_dataset_id is not None else None,
    }
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
