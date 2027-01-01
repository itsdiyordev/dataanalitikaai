"""Sanitized retry error-code allowlist and overflow-safe capped exponential backoff."""

import random

from outbox_dispatcher.errors import InvalidErrorCodeError

# Finite allowlist of sanitized error codes allowed in ``outbox_events.last_error_code``.
# Raw exception text, SQL, URLs, credentials, and payloads MUST NEVER be persisted.
ALLOWED_OUTBOX_ERROR_CODES: frozenset[str] = frozenset(
    {
        "UNSUPPORTED_EVENT_TYPE",
        "PUBLISH_VALIDATION_ERROR",
        "PUBLISH_SERIALIZATION_ERROR",
        "PUBLISH_REJECTED",
        "PUBLISH_CONNECTION_ERROR",
        "PUBLISH_TIMEOUT",
        "PUBLISH_BROKER_ERROR",
        "PUBLISH_AMBIGUOUS_OUTCOME",
        "SERIALIZATION_ERROR",
        "UNKNOWN_DISPATCH_ERROR",
    }
)

_MAX_EXPONENT = 62


def validate_error_code(error_code: str) -> str:
    """Validate ``error_code`` against the finite sanitized allowlist."""
    if not isinstance(error_code, str) or error_code not in ALLOWED_OUTBOX_ERROR_CODES:
        raise InvalidErrorCodeError()
    return error_code


def compute_retry_delay_seconds(
    attempt_count: int,
    *,
    base_seconds: float,
    max_seconds: float,
    jitter_ratio: float,
    rng: random.Random | None = None,
) -> float:
    """Compute bounded exponential backoff with jitter without overflow risk.

    Formula:
        ``delay = min(base_seconds * 2**(attempt_count - 1), max_seconds)``
        with uniform jitter in ``[1 - jitter_ratio, 1 + jitter_ratio]``,
        final result clamped to ``[0.0, max_seconds]``.
    """
    if attempt_count < 1:
        raise ValueError("attempt_count must be >= 1.")
    if base_seconds <= 0:
        raise ValueError("base_seconds must be > 0.")
    if max_seconds < base_seconds:
        raise ValueError("max_seconds must be >= base_seconds.")
    if not (0.0 <= jitter_ratio <= 0.5):
        raise ValueError("jitter_ratio must be within [0.0, 0.5].")

    exponent = attempt_count - 1
    if exponent >= _MAX_EXPONENT:
        capped = max_seconds
    else:
        multiplier = 1 << exponent
        # Avoid float overflow even if base_seconds is large.
        capped = (
            max_seconds if base_seconds >= max_seconds / multiplier else base_seconds * multiplier
        )

    if jitter_ratio > 0.0:
        generator = rng or random.SystemRandom()
        factor = generator.uniform(1.0 - jitter_ratio, 1.0 + jitter_ratio)
        jittered = capped * factor
    else:
        jittered = capped

    return min(max(jittered, 0.0), max_seconds)
