"""Stable domain exceptions for Identity & Authentication (BCM-01, TASK 1.8)."""


class AuthError(Exception):
    """Base error carrying a safe client-facing code, message, and HTTP status."""

    status_code: int = 401
    code: str = "AUTH_ERROR"
    retryable: bool = False
    default_message: str = "Authentication failed."

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or self.default_message)
        self.message = message or self.default_message


class AuthNotConfiguredError(AuthError):
    status_code = 503
    code = "AUTH_NOT_CONFIGURED"
    retryable = False
    default_message = "Authentication service is not configured."


class InvalidCredentialsError(AuthError):
    status_code = 401
    code = "INVALID_CREDENTIALS"
    retryable = False
    default_message = "Invalid email or password."


class AccountDisabledError(AuthError):
    status_code = 401
    code = "INVALID_CREDENTIALS"
    retryable = False
    default_message = "Invalid email or password."


class InvalidTokenError(AuthError):
    status_code = 401
    code = "INVALID_TOKEN"
    retryable = False
    default_message = "Authentication token is invalid or expired."


class TokenExpiredError(AuthError):
    status_code = 401
    code = "TOKEN_EXPIRED"
    retryable = False
    default_message = "Authentication token is invalid or expired."


class RefreshTokenInvalidError(AuthError):
    status_code = 401
    code = "INVALID_REFRESH_TOKEN"
    retryable = False
    default_message = "Session is invalid or expired. Please sign in again."


class RefreshTokenReplayError(AuthError):
    status_code = 401
    code = "INVALID_REFRESH_TOKEN"
    retryable = False
    default_message = "Session is invalid or expired. Please sign in again."


class EmailAlreadyExistsError(AuthError):
    status_code = 409
    code = "EMAIL_ALREADY_EXISTS"
    retryable = False
    default_message = "An account with this email could not be registered."


class PasswordPolicyError(AuthError):
    status_code = 422
    code = "PASSWORD_POLICY_VIOLATION"
    retryable = False
    default_message = "Password does not meet security requirements."


class InvalidOriginError(AuthError):
    status_code = 403
    code = "INVALID_ORIGIN"
    retryable = False
    default_message = "Request origin is not permitted."


class CSRFValidationError(AuthError):
    status_code = 403
    code = "CSRF_VALIDATION_FAILED"
    retryable = False
    default_message = "CSRF validation failed."


class AuthRateLimitedError(AuthError):
    status_code = 429
    code = "AUTH_RATE_LIMITED"
    retryable = True
    default_message = "Too many authentication attempts. Please try again later."


class RateLimiterUnavailableError(AuthError):
    status_code = 503
    code = "SERVICE_UNAVAILABLE"
    retryable = True
    default_message = "Authentication protection service is temporarily unavailable."
