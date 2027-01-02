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
