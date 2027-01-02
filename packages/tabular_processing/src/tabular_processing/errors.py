"""Stable, safe error taxonomy for tabular CSV/Parquet processing (TASK 2.3).

Security rules:
- Public error messages MUST NOT contain raw row values, full file content,
  filesystem paths, storage keys, or raw PyArrow stack traces.
- Internal diagnostic causes may be attached via ``__cause__`` for logging in
  trusted backend code only.
"""

from enum import StrEnum


class ProcessingErrorCode(StrEnum):
    """Stable machine-readable error codes returned by the processing engine."""

    DATASET_FILE_EMPTY = "DATASET_FILE_EMPTY"
    DATASET_FILE_TOO_LARGE = "DATASET_FILE_TOO_LARGE"
    DATASET_TOO_MANY_ROWS = "DATASET_TOO_MANY_ROWS"
    DATASET_TOO_MANY_COLUMNS = "DATASET_TOO_MANY_COLUMNS"
    DATASET_SCHEMA_INVALID = "DATASET_SCHEMA_INVALID"
    DATASET_DUPLICATE_COLUMN = "DATASET_DUPLICATE_COLUMN"
    CSV_ENCODING_UNSUPPORTED = "CSV_ENCODING_UNSUPPORTED"
    CSV_MALFORMED_ROW = "CSV_MALFORMED_ROW"
    CSV_TYPE_MISMATCH = "CSV_TYPE_MISMATCH"
    CSV_HEADER_INVALID = "CSV_HEADER_INVALID"
    PARQUET_CORRUPT = "PARQUET_CORRUPT"
    PARQUET_METADATA_INVALID = "PARQUET_METADATA_INVALID"
    PARQUET_SCHEMA_UNSUPPORTED = "PARQUET_SCHEMA_UNSUPPORTED"
    PARQUET_RESOURCE_LIMIT = "PARQUET_RESOURCE_LIMIT"
    PROCESSING_SOURCE_NOT_SEEKABLE = "PROCESSING_SOURCE_NOT_SEEKABLE"
    PROCESSING_OUTPUT_TOO_LARGE = "PROCESSING_OUTPUT_TOO_LARGE"
    PROCESSING_CONFIG_INVALID = "PROCESSING_CONFIG_INVALID"
    PROCESSING_INTERNAL_ERROR = "PROCESSING_INTERNAL_ERROR"


class ProcessingError(Exception):
    """Base exception for all safe, classified tabular processing failures."""

    code: ProcessingErrorCode = ProcessingErrorCode.PROCESSING_INTERNAL_ERROR
    default_message: str = "Tabular processing failed."
    is_user_error: bool = False

    def __init__(
        self, message: str | None = None, *, code: ProcessingErrorCode | None = None
    ) -> None:
        if code is not None:
            self.code = code
        self.safe_message = message or self.default_message
        super().__init__(self.safe_message)


class DatasetFileEmptyError(ProcessingError):
    code = ProcessingErrorCode.DATASET_FILE_EMPTY
    default_message = "Input file is empty."
    is_user_error = True


class DatasetFileTooLargeError(ProcessingError):
    code = ProcessingErrorCode.DATASET_FILE_TOO_LARGE
    default_message = "Input file exceeds the configured maximum byte size."
    is_user_error = True


class DatasetTooManyRowsError(ProcessingError):
    code = ProcessingErrorCode.DATASET_TOO_MANY_ROWS
    default_message = "Dataset exceeds the configured maximum row count."
    is_user_error = True


class DatasetTooManyColumnsError(ProcessingError):
    code = ProcessingErrorCode.DATASET_TOO_MANY_COLUMNS
    default_message = "Dataset exceeds the configured maximum column count."
    is_user_error = True


class DatasetSchemaInvalidError(ProcessingError):
    code = ProcessingErrorCode.DATASET_SCHEMA_INVALID
    default_message = "Dataset schema is invalid."
    is_user_error = True


class DatasetDuplicateColumnError(ProcessingError):
    code = ProcessingErrorCode.DATASET_DUPLICATE_COLUMN
    default_message = "Dataset contains duplicate column names."
    is_user_error = True


class CsvEncodingUnsupportedError(ProcessingError):
    code = ProcessingErrorCode.CSV_ENCODING_UNSUPPORTED
    default_message = "CSV encoding is unsupported or contains invalid UTF-8 bytes."
    is_user_error = True


class CsvMalformedRowError(ProcessingError):
    code = ProcessingErrorCode.CSV_MALFORMED_ROW
    default_message = "CSV contains a malformed row or invalid quoting."
    is_user_error = True


class CsvTypeMismatchError(ProcessingError):
    code = ProcessingErrorCode.CSV_TYPE_MISMATCH
    default_message = "CSV contains a value incompatible with the column data type."
    is_user_error = True


class CsvHeaderInvalidError(ProcessingError):
    code = ProcessingErrorCode.CSV_HEADER_INVALID
    default_message = "CSV header is missing or invalid."
    is_user_error = True


class ParquetCorruptError(ProcessingError):
    code = ProcessingErrorCode.PARQUET_CORRUPT
    default_message = "Parquet file is corrupt, truncated, or failed integrity verification."
    is_user_error = True


class ParquetMetadataInvalidError(ProcessingError):
    code = ProcessingErrorCode.PARQUET_METADATA_INVALID
    default_message = "Parquet metadata is invalid or inconsistent with actual data."
    is_user_error = True


class ParquetSchemaUnsupportedError(ProcessingError):
    code = ProcessingErrorCode.PARQUET_SCHEMA_UNSUPPORTED
    default_message = "Parquet schema contains unsupported nested or complex types."
    is_user_error = True


class ParquetResourceLimitError(ProcessingError):
    code = ProcessingErrorCode.PARQUET_RESOURCE_LIMIT
    default_message = "Parquet file exceeds a configured processing resource limit."
    is_user_error = True


class ProcessingSourceNotSeekableError(ProcessingError):
    code = ProcessingErrorCode.PROCESSING_SOURCE_NOT_SEEKABLE
    default_message = "Input stream must support random access (seek) for Parquet validation."
    is_user_error = False


class ProcessingOutputTooLargeError(ProcessingError):
    code = ProcessingErrorCode.PROCESSING_OUTPUT_TOO_LARGE
    default_message = "Normalized Parquet output exceeds the configured maximum byte size."
    is_user_error = True


class ProcessingConfigInvalidError(ProcessingError):
    code = ProcessingErrorCode.PROCESSING_CONFIG_INVALID
    default_message = "Processing configuration or options are invalid."
    is_user_error = True


class ProcessingInternalError(ProcessingError):
    code = ProcessingErrorCode.PROCESSING_INTERNAL_ERROR
    default_message = "An unexpected internal error occurred during tabular processing."
    is_user_error = False
