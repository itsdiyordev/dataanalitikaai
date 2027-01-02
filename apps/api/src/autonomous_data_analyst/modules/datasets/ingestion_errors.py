"""Stable domain errors for the Internal Ingestion Control & Artifact API (TASK 2.4)."""

from autonomous_data_analyst.modules.datasets.errors import DatasetError


class InternalAuthInvalidError(DatasetError):
    status_code = 401
    code = "INTERNAL_AUTH_INVALID"
    message = "Internal authentication failed."
    retryable = False


class InternalAuthForbiddenError(DatasetError):
    status_code = 403
    code = "INTERNAL_AUTH_FORBIDDEN"
    message = "Capability token does not permit this operation."
    retryable = False


class InternalAuthReplayError(DatasetError):
    status_code = 403
    code = "INTERNAL_AUTH_REPLAY"
    message = "Request nonce has already been used."
    retryable = False


class ReplayProtectionUnavailableError(DatasetError):
    status_code = 503
    code = "REPLAY_PROTECTION_UNAVAILABLE"
    message = "Replay protection service is temporarily unavailable."
    retryable = True


class IngestionLeaseBusyError(DatasetError):
    status_code = 409
    code = "LEASE_BUSY"
    message = "Dataset version is currently leased by another active worker."
    retryable = False


class IngestionLeaseLostError(DatasetError):
    status_code = 409
    code = "LEASE_LOST"
    message = "Ingestion lease is no longer held by this attempt."
    retryable = False


class IngestionBackoffActiveError(DatasetError):
    status_code = 409
    code = "BACKOFF_ACTIVE"
    message = "Dataset version retry backoff window is still active."
    retryable = False


class IngestionAttemptLimitExceededError(DatasetError):
    status_code = 409
    code = "ATTEMPT_LIMIT_EXCEEDED"
    message = "Maximum ingestion attempt count has been exceeded."
    retryable = False


class IngestionGenerationLimitExceededError(DatasetError):
    status_code = 409
    code = "GENERATION_LIMIT_EXCEEDED"
    message = "Maximum ingestion generation count has been exceeded."
    retryable = False


class RawMetadataMismatchError(DatasetError):
    status_code = 409
    code = "RAW_METADATA_MISMATCH"
    message = "Expected raw file metadata does not match stored version metadata."
    retryable = False


class AttemptMismatchError(DatasetError):
    status_code = 409
    code = "ATTEMPT_MISMATCH"
    message = "Completed version belongs to a different attempt."
    retryable = False


class VersionAlreadyFailedError(DatasetError):
    status_code = 409
    code = "VERSION_ALREADY_FAILED"
    message = "Dataset version has already reached terminal failure state."
    retryable = False


class CompletionPayloadMismatchError(DatasetError):
    status_code = 409
    code = "COMPLETION_PAYLOAD_MISMATCH"
    message = "Completion replay payload does not match persisted completion state."
    retryable = False


class RawObjectMissingError(DatasetError):
    status_code = 404
    code = "RAW_OBJECT_MISSING"
    message = "Source object could not be found in storage."
    retryable = False


class RawIntegrityMismatchError(DatasetError):
    status_code = 422
    code = "RAW_INTEGRITY_MISMATCH"
    message = "Source object failed SHA-256 integrity verification."
    retryable = False


class IntegrityMismatchError(DatasetError):
    status_code = 422
    code = "INTEGRITY_MISMATCH"
    message = "Uploaded artifact failed integrity verification."
    retryable = False


class ProcessingOutputTooLargeError(DatasetError):
    status_code = 413
    code = "PROCESSING_OUTPUT_TOO_LARGE"
    message = "Normalized Parquet output exceeds the maximum permitted size."
    retryable = False


class StorageReadFailedError(DatasetError):
    status_code = 503
    code = "STORAGE_READ_FAILED"
    message = "Failed to read object from storage."
    retryable = True


class StorageWriteFailedError(DatasetError):
    status_code = 503
    code = "STORAGE_WRITE_FAILED"
    message = "Failed to write artifact to storage."
    retryable = True


class IngestionDbUnavailableError(DatasetError):
    status_code = 503
    code = "DB_UNAVAILABLE"
    message = "Database is temporarily unavailable."
    retryable = True


class IngestionArtifactInvalidError(DatasetError):
    status_code = 422
    code = "MISSING_PARQUET_ARTIFACT"
    message = "Required staged Parquet artifact is missing or inconsistent."
    retryable = False
