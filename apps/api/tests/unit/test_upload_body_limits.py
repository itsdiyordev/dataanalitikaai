"""Direct ASGI tests for pre-parse multipart body limits & admission (TASK 2.2 remediation).

These tests drive the real FastAPI ASGI app directly with custom ``receive`` callables
so we prove BOTH the HTTP response AND how many body bytes were consumed before rejection.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings


def _make_settings(storage_root: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "_env_file": None,
        "APP_ENV": AppEnv.TEST,
        "DATABASE_URL": "postgresql+psycopg://unused:unused@127.0.0.1:5432/unused",
        "REDIS_URL": None,
        "JWT_SIGNING_KEY": "body-limit-test-jwt-signing-key-32-bytes!!",
        "AUTH_RATE_LIMIT_HMAC_KEY": "body-limit-test-hmac-signing-key-32-bytes!",
        "STORAGE_LOCAL_ROOT": str(storage_root),
        "STORAGE_MAX_OBJECT_SIZE_BYTES": 10_000,
        "UPLOAD_MULTIPART_OVERHEAD_BYTES": 65_536,  # total max_body_size = 75_536 bytes
        "UPLOAD_MAX_FIELD_SIZE_BYTES": 2048,
        "UPLOAD_MAX_GLOBAL_CONCURRENT": 4,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _multipart_body(
    *,
    boundary: str,
    fields: list[tuple[str, bytes]] = (),
    files: list[tuple[str, str, str, bytes]] = (),
) -> bytes:
    parts: list[bytes] = []
    b = boundary.encode("ascii")
    for name, value in fields:
        parts.append(
            b"--" + b + b"\r\n"
            b'Content-Disposition: form-data; name="'
            + name.encode("utf-8")
            + b'"\r\n\r\n'
            + value
            + b"\r\n"
        )
    for field_name, filename, content_type, data in files:
        parts.append(
            b"--" + b + b"\r\n"
            b'Content-Disposition: form-data; name="'
            + field_name.encode("utf-8")
            + b'"; filename="'
            + filename.encode("utf-8")
            + b'"\r\n'
            b"Content-Type: " + content_type.encode("ascii") + b"\r\n\r\n" + data + b"\r\n"
        )
    parts.append(b"--" + b + b"--\r\n")
    return b"".join(parts)


async def _call_asgi(
    app: Any,
    *,
    method: str,
    path: str,
    headers: list[tuple[bytes, bytes]],
    chunks: list[bytes],
) -> tuple[int, dict[str, str], bytes, int]:
    """Send raw ASGI HTTP request and return (status, headers, body, bytes_pulled)."""
    bytes_pulled = 0
    idx = 0
    status_code = 0
    resp_headers: dict[str, str] = {}
    body_parts: list[bytes] = []

    async def receive() -> dict[str, Any]:
        nonlocal bytes_pulled, idx
        if idx >= len(chunks):
            return {"type": "http.request", "body": b"", "more_body": False}
        chunk = chunks[idx]
        idx += 1
        bytes_pulled += len(chunk)
        return {"type": "http.request", "body": chunk, "more_body": idx < len(chunks)}

    async def send(message: dict[str, Any]) -> None:
        nonlocal status_code
        if message["type"] == "http.response.start":
            status_code = int(message["status"])
            for k, v in message.get("headers", []):
                resp_headers[k.decode("latin-1").lower()] = v.decode("latin-1")
        elif message["type"] == "http.response.body":
            body_parts.append(message.get("body", b""))

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "headers": headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    await app(scope, receive, send)
    return status_code, resp_headers, b"".join(body_parts), bytes_pulled


def _split_chunks(data: bytes, size: int) -> list[bytes]:
    return [data[i : i + size] for i in range(0, len(data), size)]


def _storage_counts(root: Path) -> tuple[int, int]:
    return len(list(root.rglob("*.blob"))), len(list(root.rglob("*.ada.tmp")))


def test_content_length_above_limit_reads_zero_bytes(tmp_path: Path) -> None:
    """Oversized Content-Length (even unauthenticated) returns JSON 413 with 0 bytes read."""
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    app = create_app(_make_settings(storage_root))
    max_body = 10_000 + 65_536

    status, headers, raw, pulled = asyncio.run(
        _call_asgi(
            app,
            method="POST",
            path="/api/v1/datasets/uploads",
            headers=[
                (b"content-type", b"multipart/form-data; boundary=BOUND"),
                (b"content-length", str(max_body + 1).encode("ascii")),
            ],
            chunks=[b"x" * 16_384, b"y" * 16_384],
        )
    )
    assert status == 413
    assert "application/json" in headers.get("content-type", "")
    assert b"UPLOAD_TOO_LARGE" in raw
    assert pulled == 0
    assert _storage_counts(storage_root) == (0, 0)


def test_invalid_and_negative_content_length_rejected_without_reading(tmp_path: Path) -> None:
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    app = create_app(_make_settings(storage_root))

    for bad_cl in (b"-1", b"not-a-number"):
        status, _hdrs, raw, pulled = asyncio.run(
            _call_asgi(
                app,
                method="POST",
                path="/api/v1/datasets/uploads",
                headers=[
                    (b"content-type", b"multipart/form-data; boundary=BOUND"),
                    (b"content-length", bad_cl),
                ],
                chunks=[b"x" * 4096],
            )
        )
        assert status == 400
        assert b"BAD_REQUEST" in raw
        assert pulled == 0


def test_missing_content_length_and_chunked_transfer_abort_mid_stream(tmp_path: Path) -> None:
    """Requests without Content-Length or with chunked TE abort before full body is pulled."""
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    app = create_app(_make_settings(storage_root))
    boundary = "CHUNKBOUND"
    big_file = b"a,b\n" + b"1,2\n" * 60_000  # ~240 KB >> 75_536 limit
    body = _multipart_body(
        boundary=boundary,
        fields=[(b"name".decode(), b"Big")],
        files=[("file", "big.csv", "text/csv", big_file)],
    )
    assert len(body) > 200_000
    chunks = _split_chunks(body, 16_384)

    for extra_headers in ([], [(b"transfer-encoding", b"chunked")]):
        status, headers, raw, pulled = asyncio.run(
            _call_asgi(
                app,
                method="POST",
                path="/api/v1/datasets/uploads",
                headers=[
                    (b"content-type", f"multipart/form-data; boundary={boundary}".encode("ascii")),
                    *extra_headers,
                ],
                chunks=chunks,
            )
        )
        assert status == 413, raw
        assert "application/json" in headers.get("content-type", "")
        assert b"PAYLOAD_TOO_LARGE" in raw or b"UPLOAD_TOO_LARGE" in raw
        # Must abort well before consuming the full ~240 KB body.
        assert pulled < len(body)
        assert pulled <= 75_536 + 16_384
        assert _storage_counts(storage_root) == (0, 0)


def test_strict_form_limits_fields_files_and_part_size(tmp_path: Path) -> None:
    """Route-level form_limits reject extra files, extra fields, and oversized text parts."""
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    app = create_app(_make_settings(storage_root))
    boundary = "LIMBOUND"
    small_csv = b"a,b\n1,2\n"

    cases = [
        # Too many file parts on /uploads
        (
            "/api/v1/datasets/uploads",
            _multipart_body(
                boundary=boundary,
                fields=[("name", b"Valid")],
                files=[
                    ("file", "a.csv", "text/csv", small_csv),
                    ("extra", "b.csv", "text/csv", small_csv),
                ],
            ),
        ),
        # Too many text fields on /uploads (max_fields=3)
        (
            "/api/v1/datasets/uploads",
            _multipart_body(
                boundary=boundary,
                fields=[
                    ("name", b"Valid"),
                    ("description", b"ok"),
                    ("tags", b"[]"),
                    ("extra_field", b"boom"),
                ],
                files=[("file", "a.csv", "text/csv", small_csv)],
            ),
        ),
        # Oversized text field (> UPLOAD_MAX_FIELD_SIZE_BYTES = 2048)
        (
            "/api/v1/datasets/uploads",
            _multipart_body(
                boundary=boundary,
                fields=[("name", b"Valid"), ("description", b"x" * 4096)],
                files=[("file", "a.csv", "text/csv", small_csv)],
            ),
        ),
        # Any text field on /versions/uploads (max_fields=0)
        (
            "/api/v1/datasets/00000000-0000-0000-0000-000000000001/versions/uploads",
            _multipart_body(
                boundary=boundary,
                fields=[("name", b"unexpected")],
                files=[("file", "a.csv", "text/csv", small_csv)],
            ),
        ),
        # Too many files on /versions/uploads
        (
            "/api/v1/datasets/00000000-0000-0000-0000-000000000001/versions/uploads",
            _multipart_body(
                boundary=boundary,
                files=[
                    ("file", "a.csv", "text/csv", small_csv),
                    ("file2", "b.csv", "text/csv", small_csv),
                ],
            ),
        ),
        # Malformed multipart body
        (
            "/api/v1/datasets/uploads",
            b"--LIMBOUND\r\nbroken multipart without closing boundary",
        ),
    ]

    for path, body in cases:
        status, _headers, raw, _pulled = asyncio.run(
            _call_asgi(
                app,
                method="POST",
                path=path,
                headers=[
                    (b"content-type", f"multipart/form-data; boundary={boundary}".encode("ascii")),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
                chunks=[body],
            )
        )
        assert status == 400, f"{path}: expected 400, got {status} {raw!r}"
        assert b"BAD_REQUEST" in raw
        assert _storage_counts(storage_root) == (0, 0)


def test_concurrent_oversized_uploads_and_pre_parse_admission_guard(tmp_path: Path) -> None:
    """Concurrent oversized uploads reject cleanly and release all admission slots."""
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    app = create_app(_make_settings(storage_root, UPLOAD_MAX_GLOBAL_CONCURRENT=1))
    boundary = "CONCBOUND"
    body = _multipart_body(
        boundary=boundary,
        fields=[("name", b"Big")],
        files=[("file", "big.csv", "text/csv", b"a,b\n" + b"1,2\n" * 40_000)],
    )
    chunks = _split_chunks(body, 16_384)

    async def run_concurrent() -> None:
        results = await asyncio.gather(
            *(
                _call_asgi(
                    app,
                    method="POST",
                    path="/api/v1/datasets/uploads",
                    headers=[
                        (
                            b"content-type",
                            f"multipart/form-data; boundary={boundary}".encode("ascii"),
                        ),
                    ],
                    chunks=chunks,
                )
                for _ in range(5)
            )
        )
        statuses = [r[0] for r in results]
        assert all(code in {413, 429} for code in statuses), statuses
        assert app.state.global_upload_admission_guard.active_count == 0

        # Explicitly saturate pre-parse admission guard and prove 0 bytes pulled.
        assert await app.state.global_upload_admission_guard.try_acquire()
        try:
            st, hdrs, raw, pulled = await _call_asgi(
                app,
                method="POST",
                path="/api/v1/datasets/uploads",
                headers=[
                    (b"content-type", f"multipart/form-data; boundary={boundary}".encode("ascii")),
                    (b"content-length", b"100"),
                ],
                chunks=[b"a" * 100],
            )
            assert st == 429
            assert "application/json" in hdrs.get("content-type", "")
            assert b"UPLOAD_CONCURRENCY_LIMIT" in raw
            assert pulled == 0
        finally:
            await app.state.global_upload_admission_guard.release()
        assert app.state.global_upload_admission_guard.active_count == 0

    asyncio.run(run_concurrent())
    assert _storage_counts(storage_root) == (0, 0)


def test_admission_guard_cannot_be_bypassed_by_invalid_or_noncanonical_dataset_id(
    tmp_path: Path,
) -> None:
    """Round 2 P1: invalid/non-canonical dataset_id paths MUST hit GlobalUploadAdmissionGuard."""
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    app = create_app(_make_settings(storage_root, UPLOAD_MAX_GLOBAL_CONCURRENT=1))
    boundary = "BYPASSBOUND"
    body = _multipart_body(
        boundary=boundary,
        files=[("file", "a.csv", "text/csv", b"a,b\n1,2\n")],
    )
    bypass_paths = [
        "/api/v1/datasets/not-a-uuid/versions/uploads",
        "/api/v1/datasets/00000000000000000000000000000001/versions/uploads",
        "/api/v1/datasets/00000000-0000-0000-0000-000000000001/versions/uploads",
        "/api/v1/datasets/00000000-0000-0000-0000-000000000001/versions/uploads/",
        "/api/v1/datasets/not-a-uuid/versions/uploads/",
        "/api/v1/datasets/uploads/",
    ]

    async def run_check() -> None:
        assert await app.state.global_upload_admission_guard.try_acquire()
        try:
            for path in bypass_paths:
                st, hdrs, raw, pulled = await _call_asgi(
                    app,
                    method="POST",
                    path=path,
                    headers=[
                        (
                            b"content-type",
                            f"multipart/form-data; boundary={boundary}".encode("ascii"),
                        ),
                        (b"content-length", str(len(body)).encode("ascii")),
                    ],
                    chunks=[body],
                )
                assert st == 429, f"{path}: expected 429, got {st} {raw!r}"
                assert "application/json" in hdrs.get("content-type", "")
                assert b"UPLOAD_CONCURRENCY_LIMIT" in raw
                assert pulled == 0, f"{path}: expected 0 bytes pulled, got {pulled}"

            # Oversized body to invalid dataset_id also rejected before full read.
            big_body = _multipart_body(
                boundary=boundary,
                files=[("file", "big.csv", "text/csv", b"a,b\n" + b"1,2\n" * 40_000)],
            )
            st_big, _h, raw_big, pulled_big = await _call_asgi(
                app,
                method="POST",
                path="/api/v1/datasets/not-a-uuid/versions/uploads",
                headers=[
                    (b"content-type", f"multipart/form-data; boundary={boundary}".encode("ascii")),
                    (b"content-length", str(len(big_body)).encode("ascii")),
                ],
                chunks=_split_chunks(big_body, 16_384),
            )
            assert st_big == 413
            assert b"UPLOAD_TOO_LARGE" in raw_big
            assert pulled_big == 0
        finally:
            await app.state.global_upload_admission_guard.release()

        assert app.state.global_upload_admission_guard.active_count == 0
        # When admission slot is free, valid UUID route passes middleware into FastAPI
        # (returns 401 when DB is active or 503 when lifespan-less unit app has no DB).
        st_ok, _h2, raw_ok, _p2 = await _call_asgi(
            app,
            method="POST",
            path="/api/v1/datasets/00000000-0000-0000-0000-000000000001/versions/uploads",
            headers=[
                (b"content-type", f"multipart/form-data; boundary={boundary}".encode("ascii")),
                (b"content-length", str(len(body)).encode("ascii")),
            ],
            chunks=[body],
        )
        assert st_ok in {401, 503}, raw_ok

    asyncio.run(run_check())
    assert _storage_counts(storage_root) == (0, 0)
