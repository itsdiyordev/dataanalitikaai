"""Async httpx streaming client for `/internal/v1/ingestion/*` (TASK 2.4).

Security rules:
- Generates a fresh CSPRNG UUID v4 ``X-Internal-Nonce``, fresh UTC epoch
  ``X-Internal-Timestamp``, and recomputes ``X-Internal-Signature`` on every
  ``POST .../claim`` call (including legitimate retries after network errors).
- Holds ONLY the service HMAC active key (`INGESTION_HMAC_ACTIVE_KEY`) — never
  receives capability signing secrets, PostgreSQL creds, or JWT_SIGNING_KEY.
- Never logs secret values, signatures, capability tokens, or raw data.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid4

import httpx

CLAIM_REQUEST_PATH = "/internal/v1/ingestion/attempts/claim"


class _WritableSink(Protocol):
    def write(self, data: bytes, /) -> int: ...


def _sign_claim(secret: str, timestamp: str, nonce: str, body_bytes: bytes) -> str:
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"v1\nPOST\n{CLAIM_REQUEST_PATH}\n{timestamp}\n{nonce}\n{body_sha256}".encode()
    digest = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return f"v1={digest}"


@dataclass(frozen=True, slots=True)
class ApiResponseError(Exception):
    """Sanitized HTTP error returned by the Internal Ingestion API."""

    status_code: int
    code: str
    retryable: bool

    def __str__(self) -> str:
        return f"Internal API error {self.status_code} ({self.code})"


def _parse_error_code(response: httpx.Response) -> tuple[str, bool]:
    try:
        data = response.json()
        err = data.get("error") if isinstance(data, dict) else None
        if isinstance(err, dict):
            code = str(err.get("code", "HTTP_ERROR"))
            retryable = bool(err.get("retryable", response.status_code >= 500))
            return code, retryable
    except Exception:
        pass
    return f"HTTP_{response.status_code}", response.status_code >= 500


async def _iter_file_chunks(path: Path, chunk_size: int = 1_048_576) -> AsyncIterator[bytes]:
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            yield chunk


class InternalIngestionClient:
    """Thin async client for the Scoped Internal Ingestion Control & Artifact API."""

    def __init__(
        self,
        *,
        base_url: str,
        active_key_id: str,
        active_key: str,
        http_timeout_seconds: float = 10.0,
        stream_timeout_seconds: float = 120.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._kid = active_key_id
        self._secret = active_key
        self._http_timeout = http_timeout_seconds
        self._stream_timeout = stream_timeout_seconds
        self._transport = transport

    def _make_client(self, *, timeout_s: float) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self._base_url,
            timeout=httpx.Timeout(timeout_s, connect=min(5.0, timeout_s)),
            transport=self._transport,
            follow_redirects=False,
        )

    async def claim_attempt(
        self,
        *,
        payload: dict[str, Any],
        correlation_id: str | None = None,
    ) -> dict[str, Any]:
        """POST ``/internal/v1/ingestion/attempts/claim`` with fresh nonce + HMAC."""
        body_bytes = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        timestamp = str(int(time.time()))
        nonce = str(uuid4())
        signature = _sign_claim(self._secret, timestamp, nonce, body_bytes)
        headers = {
            "Content-Type": "application/json",
            "X-Internal-Key-Id": self._kid,
            "X-Internal-Timestamp": timestamp,
            "X-Internal-Nonce": nonce,
            "X-Internal-Signature": signature,
        }
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id

        async with self._make_client(timeout_s=self._http_timeout) as client:
            resp = await client.post(CLAIM_REQUEST_PATH, content=body_bytes, headers=headers)
        if resp.status_code >= 400:
            code, retryable = _parse_error_code(resp)
            raise ApiResponseError(status_code=resp.status_code, code=code, retryable=retryable)
        result: dict[str, Any] = resp.json()
        return result

    async def heartbeat(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        current_stage: str,
    ) -> dict[str, Any]:
        async with self._make_client(timeout_s=self._http_timeout) as client:
            resp = await client.post(
                f"/internal/v1/ingestion/attempts/{attempt_id}/heartbeat",
                json={"current_stage": current_stage},
                headers={"Authorization": f"Bearer {capability_token}"},
            )
        if resp.status_code >= 400:
            code, retryable = _parse_error_code(resp)
            raise ApiResponseError(status_code=resp.status_code, code=code, retryable=retryable)
        result: dict[str, Any] = resp.json()
        return result

    async def download_raw_to_file(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        dest_path: Path | None = None,
        sink: _WritableSink | None = None,
        expected_sha256: str,
        max_bytes: int,
    ) -> tuple[int, str]:
        """Stream raw object to a quota-enforced sink (or seekable temp file)."""
        if sink is None and dest_path is None:
            raise ValueError("Either sink or dest_path must be provided.")
        hasher = hashlib.sha256()
        total = 0
        async with (
            self._make_client(timeout_s=self._stream_timeout) as client,
            client.stream(
                "GET",
                f"/internal/v1/ingestion/attempts/{attempt_id}/raw",
                headers={"Authorization": f"Bearer {capability_token}"},
            ) as resp,
        ):
            if resp.status_code >= 400:
                await resp.aread()
                code, retryable = _parse_error_code(resp)
                raise ApiResponseError(status_code=resp.status_code, code=code, retryable=retryable)
            if sink is not None:
                async for chunk in resp.aiter_bytes(chunk_size=1_048_576):
                    total += len(chunk)
                    if total > max_bytes:
                        raise ApiResponseError(
                            status_code=413,
                            code="DATASET_FILE_TOO_LARGE",
                            retryable=False,
                        )
                    hasher.update(chunk)
                    sink.write(chunk)
            else:
                assert dest_path is not None
                with dest_path.open("wb") as fh:
                    async for chunk in resp.aiter_bytes(chunk_size=1_048_576):
                        total += len(chunk)
                        if total > max_bytes:
                            raise ApiResponseError(
                                status_code=413,
                                code="DATASET_FILE_TOO_LARGE",
                                retryable=False,
                            )
                        hasher.update(chunk)
                        fh.write(chunk)
        digest = hasher.hexdigest()
        if digest != expected_sha256:
            raise ApiResponseError(
                status_code=422,
                code="RAW_INTEGRITY_MISMATCH",
                retryable=False,
            )
        return total, digest

    async def update_status(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        target_status: str,
        correlation_id: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {capability_token}"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        async with self._make_client(timeout_s=self._http_timeout) as client:
            resp = await client.post(
                f"/internal/v1/ingestion/attempts/{attempt_id}/status",
                json={"target_status": target_status},
                headers=headers,
            )
        if resp.status_code >= 400:
            code, retryable = _parse_error_code(resp)
            raise ApiResponseError(status_code=resp.status_code, code=code, retryable=retryable)
        result: dict[str, Any] = resp.json()
        return result

    async def upload_parquet_file(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        source_path: Path,
        sha256: str,
        size_bytes: int,
        correlation_id: str | None = None,
    ) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {capability_token}",
            "Content-Type": "application/octet-stream",
            "Content-Length": str(size_bytes),
            "X-Content-SHA256": sha256,
        }
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        async with self._make_client(timeout_s=self._stream_timeout) as client:
            resp = await client.put(
                f"/internal/v1/ingestion/attempts/{attempt_id}/parquet",
                content=_iter_file_chunks(source_path),
                headers=headers,
            )
        if resp.status_code >= 400:
            code, retryable = _parse_error_code(resp)
            raise ApiResponseError(status_code=resp.status_code, code=code, retryable=retryable)
        result: dict[str, Any] = resp.json()
        return result

    async def complete_attempt(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {capability_token}"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        async with self._make_client(timeout_s=self._http_timeout) as client:
            resp = await client.post(
                f"/internal/v1/ingestion/attempts/{attempt_id}/complete",
                json=payload,
                headers=headers,
            )
        if resp.status_code >= 400:
            code, retryable = _parse_error_code(resp)
            raise ApiResponseError(status_code=resp.status_code, code=code, retryable=retryable)
        result: dict[str, Any] = resp.json()
        return result

    async def fail_attempt(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        error_code: str,
        retryable: bool,
        stage: str,
        correlation_id: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {capability_token}"}
        if correlation_id:
            headers["X-Correlation-ID"] = correlation_id
        async with self._make_client(timeout_s=self._http_timeout) as client:
            resp = await client.post(
                f"/internal/v1/ingestion/attempts/{attempt_id}/fail",
                json={
                    "error_code": error_code,
                    "retryable": retryable,
                    "stage": stage,
                },
                headers=headers,
            )
        if resp.status_code >= 400:
            code, r_flag = _parse_error_code(resp)
            raise ApiResponseError(status_code=resp.status_code, code=code, retryable=r_flag)
        result: dict[str, Any] = resp.json()
        return result
