"""Shared synthetic fixtures and helpers for tabular_processing tests (TASK 2.3)."""

from __future__ import annotations

import io
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq


class NonSeekableReader(io.RawIOBase):
    """Readable stream wrapper that explicitly disallows seek()."""

    def __init__(self, data: bytes) -> None:
        super().__init__()
        self._inner = io.BytesIO(data)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False

    def read(self, size: int = -1) -> bytes:
        return self._inner.read(size)


def make_parquet_bytes(
    table: pa.Table,
    *,
    row_group_size: int | None = None,
    compression: str | None = "zstd",
    write_page_checksum: bool = True,
    store_schema: bool = True,
) -> bytes:
    """Serialize a PyArrow Table into in-memory Parquet bytes for synthetic tests."""
    buf = io.BytesIO()
    pq.write_table(
        table,
        buf,
        row_group_size=row_group_size,
        compression=compression,
        write_page_checksum=write_page_checksum,
        store_schema=store_schema,
    )
    return buf.getvalue()


def make_extension_table() -> pa.Table:
    """Create a table containing a registered Arrow ExtensionType for rejection tests."""

    class TagType(pa.ExtensionType):  # type: ignore[misc]
        def __init__(self) -> None:
            super().__init__(pa.string(), "test.tag_ext")

        def __arrow_ext_serialize__(self) -> bytes:
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type: Any, serialized: bytes) -> TagType:
            _ = (storage_type, serialized)
            return cls()

    ext_type = TagType()
    arr = pa.ExtensionArray.from_storage(ext_type, pa.array(["a", "b"], type=pa.string()))
    return pa.table({"tag": arr})
