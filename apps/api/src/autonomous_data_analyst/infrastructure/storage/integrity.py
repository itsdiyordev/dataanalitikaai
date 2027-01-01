"""Streaming SHA-256 hashing and constant-time integrity verification helpers."""

import hashlib
import hmac
from typing import BinaryIO

from autonomous_data_analyst.ports.storage import normalize_sha256_hex


def compute_stream_sha256_and_size(
    stream: BinaryIO,
    *,
    chunk_size: int,
) -> tuple[str, int]:
    """Compute SHA-256 hex digest and byte count of a binary stream in bounded chunks."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be at least 1.")
    hasher = hashlib.sha256()
    total_bytes = 0
    while True:
        chunk = stream.read(chunk_size)
        if not chunk:
            break
        hasher.update(chunk)
        total_bytes += len(chunk)
    return hasher.hexdigest(), total_bytes


def digests_match(actual_sha256: str, expected_sha256: str) -> bool:
    """Compare two SHA-256 hex digests in constant time."""
    actual = normalize_sha256_hex(actual_sha256)
    expected = normalize_sha256_hex(expected_sha256)
    return hmac.compare_digest(actual, expected)


def verify_stream_sha256(
    stream: BinaryIO,
    expected_sha256: str,
    *,
    chunk_size: int,
) -> tuple[bool, str, int]:
    """Stream-verify a binary object against an expected SHA-256 digest."""
    expected = normalize_sha256_hex(expected_sha256)
    actual, size_bytes = compute_stream_sha256_and_size(stream, chunk_size=chunk_size)
    return hmac.compare_digest(actual, expected), actual, size_bytes
