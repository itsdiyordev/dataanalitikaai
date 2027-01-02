"""Domain errors for Dataset Registry & Versioning (MOD-05)."""


class DatasetError(Exception):
    """Base error for dataset registry operations."""

    status_code: int = 400
    code: str = "DATASET_ERROR"
    message: str = "Dataset operation failed."
    retryable: bool = False

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or self.message)
        if message is not None:
            self.message = message


class DatasetNotFoundError(DatasetError):
    """Returned for missing or cross-workspace dataset IDs without revealing existence."""

    status_code = 404
    code = "DATASET_NOT_FOUND"
    message = "Dataset not found."


class DatasetVersionNotFoundError(DatasetError):
    """Returned for missing, cross-dataset, or cross-workspace version IDs."""

    status_code = 404
    code = "DATASET_VERSION_NOT_FOUND"
    message = "Dataset version not found."


class InvalidDatasetStateTransitionError(DatasetError):
    """Raised when a dataset lifecycle transition is not permitted."""

    status_code = 409
    code = "INVALID_DATASET_STATE_TRANSITION"
    message = "Requested dataset state transition is not permitted."


class InvalidVersionStateTransitionError(DatasetError):
    """Raised when a dataset version lifecycle transition is not permitted."""

    status_code = 409
    code = "INVALID_VERSION_STATE_TRANSITION"
    message = "Requested dataset version state transition is not permitted."


class DatasetValidationError(DatasetError):
    """Raised when dataset or version invariants fail domain validation."""

    status_code = 422
    code = "DATASET_VALIDATION_ERROR"
    message = "Dataset validation failed."


class DuplicateVersionNumberError(DatasetError):
    """Raised if database uniqueness rejects a conflicting version number."""

    status_code = 409
    code = "DUPLICATE_DATASET_VERSION"
    message = "Dataset version number already exists."
    retryable = True


class UnsupportedFileFormatError(DatasetError):
    """Raised for unsupported extensions (including XLSX while OD-008 stays OPEN)."""

    status_code = 422
    code = "UNSUPPORTED_FILE_FORMAT"
    message = "Unsupported file format. Only CSV and Parquet are currently supported."


class EmptyUploadFileError(DatasetError):
    """Raised when an uploaded file contains zero bytes."""

    status_code = 422
    code = "EMPTY_FILE"
    message = "Uploaded file must not be empty."


class UploadTooLargeError(DatasetError):
    """Raised when Content-Length or streamed byte count exceeds the allowed limit."""

    status_code = 413
    code = "UPLOAD_TOO_LARGE"
    message = "Uploaded file exceeds the maximum allowed size."


class InvalidUploadFilenameError(DatasetError):
    """Raised for unsafe, empty, control-char, or path-containing filenames."""

    status_code = 422
    code = "INVALID_FILENAME"
    message = "Uploaded filename is invalid."


class InvalidFileContentError(DatasetError):
    """Raised when file content fails bounded format verification."""

    status_code = 422
    code = "INVALID_FILE_CONTENT"
    message = "Uploaded file content does not match the expected format."


class MimeTypeMismatchError(DatasetError):
    """Raised when declared multipart Content-Type conflicts with file format."""

    status_code = 422
    code = "MIME_TYPE_MISMATCH"
    message = "Declared Content-Type does not match the uploaded file format."


class InvalidIdempotencyKeyError(DatasetError):
    """Raised when Idempotency-Key header violates length or character rules."""

    status_code = 422
    code = "INVALID_IDEMPOTENCY_KEY"
    message = "Invalid Idempotency-Key header."


class IdempotencyConflictError(DatasetError):
    """Raised when an Idempotency-Key is reused with a different request payload."""

    status_code = 409
    code = "IDEMPOTENCY_CONFLICT"
    message = "Idempotency-Key has already been used with a different request payload."


class UploadInProgressError(DatasetError):
    """Raised when an upload with the same Idempotency-Key is already in progress."""

    status_code = 409
    code = "UPLOAD_IN_PROGRESS"
    message = "An upload with this Idempotency-Key is already in progress."
    retryable = True


class UploadRateLimitedError(DatasetError):
    """Raised when workspace upload rate limit is exceeded."""

    status_code = 429
    code = "UPLOAD_RATE_LIMITED"
    message = "Too many upload requests. Please retry later."
    retryable = True


class UploadConcurrencyLimitError(DatasetError):
    """Raised when workspace concurrent upload limit is exceeded."""

    status_code = 429
    code = "UPLOAD_CONCURRENCY_LIMIT"
    message = "Too many concurrent uploads in progress. Please retry later."
    retryable = True


class UploadStorageError(DatasetError):
    """Raised when persisting the uploaded file to StorageBackend fails."""

    status_code = 500
    code = "UPLOAD_STORAGE_FAILED"
    message = "Failed to store uploaded file."
    retryable = True


class UploadInterruptedError(DatasetError):
    """Raised when the client disconnects or cancels the upload mid-stream."""

    status_code = 400
    code = "UPLOAD_INTERRUPTED"
    message = "Upload stream was interrupted before completion."
    retryable = True


class UploadCommitUncertainError(DatasetError):
    """Raised when DB commit outcome cannot be confirmed; object is preserved safely."""

    status_code = 503
    code = "UPLOAD_COMMIT_UNCERTAIN"
    message = (
        "Upload commit outcome could not be confirmed. The stored file has been "
        "preserved for reconciliation; please retry with the same Idempotency-Key."
    )
    retryable = True
