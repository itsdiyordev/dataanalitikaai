"""Argon2id password hashing and policy validation (OD-002, ADR-002, SEC-001).

Security properties:
- Uses ``argon2-cffi`` with explicit ``Type.ID`` (Argon2id) and per-password random salt.
- OWASP baseline defaults: memory_cost=19456 KiB (19 MiB), time_cost=2, parallelism=1.
- NFKC Unicode normalization applied consistently before policy check, hash, and verify.
- Supports Unicode and whitespace; no arbitrary character-composition rules.
- Never silently truncates; enforces explicit min/max length bounds.
- Offloads CPU/memory-intensive hashing and verification via ``asyncio.to_thread``.
- Never logs plaintext passwords or encoded hashes.
"""

import asyncio
import unicodedata

from argon2 import PasswordHasher as Argon2Hasher
from argon2 import Type
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.modules.identity.errors import PasswordPolicyError


def normalize_password(password: str) -> str:
    """Apply documented NFKC Unicode normalization without stripping whitespace."""
    return unicodedata.normalize("NFKC", password)


class Argon2idPasswordHasher:
    """Production Argon2id password hasher implementing the PasswordHasher port."""

    def __init__(
        self,
        *,
        memory_cost_kib: int = 19_456,
        time_cost: int = 2,
        parallelism: int = 1,
        min_length: int = 15,
        max_length: int = 256,
    ) -> None:
        self._min_length = min_length
        self._max_length = max_length
        self._hasher = Argon2Hasher(
            time_cost=time_cost,
            memory_cost=memory_cost_kib,
            parallelism=parallelism,
            hash_len=32,
            salt_len=16,
            type=Type.ID,
        )
        # Precomputed dummy hash with matching Argon2id parameters to equalize
        # login timing when an email address does not exist.
        self._dummy_hash = self._hasher.hash("dummy-non-login-timing-equalizer-value")

    @classmethod
    def from_settings(cls, settings: Settings) -> "Argon2idPasswordHasher":
        """Create hasher using validated application settings."""
        return cls(
            memory_cost_kib=settings.auth_argon2_memory_cost_kib,
            time_cost=settings.auth_argon2_time_cost,
            parallelism=settings.auth_argon2_parallelism,
            min_length=settings.auth_password_min_length,
            max_length=settings.auth_password_max_length,
        )

    def validate_password(self, password: str) -> str:
        """Normalize password and enforce explicit length bounds without silent truncation."""
        if not isinstance(password, str):
            raise PasswordPolicyError("Password must be a string.")
        if "\x00" in password:
            raise PasswordPolicyError("Password contains an invalid character.")
        normalized = normalize_password(password)
        if len(normalized) < self._min_length:
            raise PasswordPolicyError(f"Password must be at least {self._min_length} characters.")
        if len(normalized) > self._max_length:
            raise PasswordPolicyError(f"Password must not exceed {self._max_length} characters.")
        return normalized

    async def hash_password(self, password: str) -> str:
        """Validate, normalize, and hash a password in a bounded worker thread."""
        normalized = self.validate_password(password)
        return await asyncio.to_thread(self._hasher.hash, normalized)

    def _verify_sync(self, password_hash: str, normalized_password: str) -> bool:
        try:
            return self._hasher.verify(password_hash, normalized_password)
        except (VerifyMismatchError, VerificationError, InvalidHashError):
            return False

    async def verify_password(self, password_hash: str, password: str) -> bool:
        """Verify a candidate password against an Argon2id hash without blocking the loop."""
        if not isinstance(password, str) or "\x00" in password:
            return False
        normalized = normalize_password(password)
        if len(normalized) > self._max_length:
            return False
        return await asyncio.to_thread(self._verify_sync, password_hash, normalized)

    async def verify_dummy(self, password: str) -> None:
        """Run a dummy Argon2id verification to reduce user-enumeration timing deltas."""
        candidate = normalize_password(password)[: self._max_length] if password else "dummy"
        await asyncio.to_thread(self._verify_sync, self._dummy_hash, candidate)

    def needs_rehash(self, password_hash: str) -> bool:
        """Return True if stored hash parameters differ from current configuration."""
        try:
            return self._hasher.check_needs_rehash(password_hash)
        except InvalidHashError:
            return True
