"""Unit tests for password hashing, JWT verification, email normalization, and auth config."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import jwt
import pytest
from pydantic import ValidationError

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.modules.identity.errors import (
    AuthNotConfiguredError,
    InvalidTokenError,
    PasswordPolicyError,
    TokenExpiredError,
)
from autonomous_data_analyst.modules.identity.passwords import Argon2idPasswordHasher
from autonomous_data_analyst.modules.identity.tokens import (
    JWTService,
    generate_opaque_token,
    hash_token_sha256,
    normalize_email,
)

TEST_KEY = "unit-test-jwt-signing-key-with-at-least-32-bytes!"


def test_argon2id_hash_verify_salt_unicode_and_params() -> None:
    hasher = Argon2idPasswordHasher(
        memory_cost_kib=19_456,
        time_cost=2,
        parallelism=1,
        min_length=15,
        max_length=256,
    )
    pw_unicode = "привет мир 🔒 passphrase"
    h1 = asyncio.run(hasher.hash_password(pw_unicode))
    h2 = asyncio.run(hasher.hash_password(pw_unicode))

    assert h1.startswith("$argon2id$")
    assert "m=19456,t=2,p=1" in h1
    assert h1 != h2  # unique random salt per hash
    assert asyncio.run(hasher.verify_password(h1, pw_unicode)) is True
    assert asyncio.run(hasher.verify_password(h1, pw_unicode + "!")) is False
    assert asyncio.run(hasher.verify_password("not-a-valid-hash", pw_unicode)) is False
    assert hasher.needs_rehash(h1) is False

    # NFKC normalization equivalence (fullwidth ASCII -> ASCII)
    pw_ascii = "abcdefghijklmno"
    pw_fullwidth = "ａｂｃｄｅｆｇｈｉｊｋｌｍｎｏ"
    h_ascii = asyncio.run(hasher.hash_password(pw_ascii))
    assert asyncio.run(hasher.verify_password(h_ascii, pw_fullwidth)) is True

    # Accepts 64+ chars without composition rules or silent truncation
    long_pw = "a" * 80
    h_long = asyncio.run(hasher.hash_password(long_pw))
    assert asyncio.run(hasher.verify_password(h_long, long_pw)) is True
    assert asyncio.run(hasher.verify_password(h_long, "a" * 79 + "b")) is False

    # Upgraded parameter detection
    stronger = Argon2idPasswordHasher(memory_cost_kib=32_768, time_cost=3, parallelism=1)
    assert stronger.needs_rehash(h1) is True

    # Dummy verification succeeds silently
    asyncio.run(hasher.verify_dummy("wrong-password-12345"))


def test_password_policy_rejects_short_oversized_and_nul() -> None:
    hasher = Argon2idPasswordHasher(min_length=15, max_length=64)
    with pytest.raises(PasswordPolicyError, match="at least 15"):
        hasher.validate_password("too-short-1234")
    with pytest.raises(PasswordPolicyError, match="must not exceed 64"):
        hasher.validate_password("x" * 65)
    with pytest.raises(PasswordPolicyError, match="invalid character"):
        hasher.validate_password("valid-length-pw\x00with-nul")


def test_jwt_issue_and_strict_validation() -> None:
    svc = JWTService(
        signing_key=TEST_KEY,
        algorithm="HS256",
        issuer="https://api.test.local",
        audience="test-aud",
        access_ttl_seconds=600,
    )
    user_id = uuid4()
    now = datetime.now(UTC)
    token, issued = svc.issue_access_token(user_id=user_id, now=now)
    verified = svc.verify_access_token(token, now=now)
    assert verified.subject == user_id
    assert verified.jti == issued.jti
    assert verified.token_type == "access"
    assert verified.issuer == "https://api.test.local"
    assert verified.audience == "test-aud"

    # Wrong signature
    other = JWTService(
        signing_key="another-signing-key-with-more-than-32-bytes!!",
        algorithm="HS256",
        issuer="https://api.test.local",
        audience="test-aud",
        access_ttl_seconds=600,
    )
    with pytest.raises(InvalidTokenError):
        other.verify_access_token(token, now=now)

    # Expired token
    past = datetime.now(UTC) - timedelta(seconds=700)
    expired_token, _ = svc.issue_access_token(user_id=user_id, now=past)
    with pytest.raises(TokenExpiredError):
        svc.verify_access_token(expired_token)

    # Wrong issuer / audience
    wrong_iss = JWTService(
        signing_key=TEST_KEY,
        algorithm="HS256",
        issuer="https://evil.local",
        audience="test-aud",
        access_ttl_seconds=600,
    )
    with pytest.raises(InvalidTokenError):
        wrong_iss.verify_access_token(token, now=now)

    wrong_aud = JWTService(
        signing_key=TEST_KEY,
        algorithm="HS256",
        issuer="https://api.test.local",
        audience="other-aud",
        access_ttl_seconds=600,
    )
    with pytest.raises(InvalidTokenError):
        wrong_aud.verify_access_token(token, now=now)

    # Wrong token type (refresh token presented as access token)
    bad_typ = jwt.encode(
        {
            "iss": "https://api.test.local",
            "aud": "test-aud",
            "sub": str(user_id),
            "jti": uuid4().hex,
            "typ": "refresh",
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=5)).timestamp()),
        },
        TEST_KEY,
        algorithm="HS256",
    )
    with pytest.raises(InvalidTokenError):
        svc.verify_access_token(bad_typ, now=now)

    # alg=none rejected
    alg_none = jwt.encode(
        {
            "iss": "https://api.test.local",
            "aud": "test-aud",
            "sub": str(user_id),
            "jti": uuid4().hex,
            "typ": "access",
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=5)).timestamp()),
        },
        "",
        algorithm="none",
    )
    with pytest.raises(InvalidTokenError):
        svc.verify_access_token(alg_none, now=now)

    # Algorithm mismatch (HS384 signed when HS256 allowlisted)
    hs384_token = jwt.encode(
        {
            "iss": "https://api.test.local",
            "aud": "test-aud",
            "sub": str(user_id),
            "jti": uuid4().hex,
            "typ": "access",
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=5)).timestamp()),
        },
        TEST_KEY,
        algorithm="HS384",
    )
    with pytest.raises(InvalidTokenError):
        svc.verify_access_token(hs384_token, now=now)

    # Missing required claim (no jti)
    missing_jti = jwt.encode(
        {
            "iss": "https://api.test.local",
            "aud": "test-aud",
            "sub": str(user_id),
            "typ": "access",
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=5)).timestamp()),
        },
        TEST_KEY,
        algorithm="HS256",
    )
    with pytest.raises(InvalidTokenError):
        svc.verify_access_token(missing_jti, now=now)

    # Missing signing key fails closed
    with pytest.raises(AuthNotConfiguredError):
        JWTService.from_settings(Settings(_env_file=None, JWT_SIGNING_KEY=None))


def test_email_normalization_and_opaque_tokens() -> None:
    assert normalize_email("  Alice.Example@EXAMPLE.COM ") == "alice.example@example.com"
    with pytest.raises(ValueError):
        normalize_email("not-an-email")
    with pytest.raises(ValueError):
        normalize_email("  ")

    t1 = generate_opaque_token(32)
    t2 = generate_opaque_token(32)
    assert t1 != t2
    assert len(t1) >= 43
    digest = hash_token_sha256(t1)
    assert len(digest) == 64
    assert digest != t1
    with pytest.raises(ValueError):
        generate_opaque_token(16)


def test_auth_settings_invariants() -> None:
    with pytest.raises(ValidationError, match="at least 32 bytes"):
        Settings(_env_file=None, JWT_SIGNING_KEY="short-key")
    with pytest.raises(ValidationError, match="at least 32 bytes"):
        Settings(_env_file=None, AUTH_RATE_LIMIT_HMAC_KEY="short-hmac")
    with pytest.raises(ValidationError, match="IDLE_TTL"):
        Settings(
            _env_file=None,
            REFRESH_TOKEN_IDLE_TTL_SECONDS=7200,
            REFRESH_TOKEN_ABSOLUTE_TTL_SECONDS=3600,
        )
    with pytest.raises(ValidationError, match="AUTH_COOKIE_SECURE must be true"):
        Settings(_env_file=None, AUTH_COOKIE_SAMESITE="none", AUTH_COOKIE_SECURE=False)
    with pytest.raises(ValidationError, match="MIN_LENGTH"):
        Settings(_env_file=None, AUTH_PASSWORD_MIN_LENGTH=80, AUTH_PASSWORD_MAX_LENGTH=64)


def test_rate_limit_hmac_differs_from_plain_sha256() -> None:
    import hashlib

    from autonomous_data_analyst.modules.identity.rate_limit import (
        hmac_identifier,
        resolve_rate_limit_hmac_key,
    )

    email = "alice@example.com"
    plain_sha = hashlib.sha256(email.encode("utf-8")).hexdigest()
    key_a = b"a" * 32
    key_b = b"b" * 32
    mac_a = hmac_identifier(key_a, email)
    mac_b = hmac_identifier(key_b, email)
    assert len(mac_a) == 64
    assert mac_a != plain_sha
    assert mac_a != mac_b

    derived = resolve_rate_limit_hmac_key(Settings(_env_file=None, JWT_SIGNING_KEY=TEST_KEY))
    assert derived != TEST_KEY.encode("utf-8")
    assert hmac_identifier(derived, email) != plain_sha
