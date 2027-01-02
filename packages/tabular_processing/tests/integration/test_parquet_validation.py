"""Integration tests for full Parquet scan and metadata consistency (TASK 2.3)."""

import io
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from conftest import make_parquet_bytes
from tabular_processing import (
    ParquetMetadataInvalidError,
    ProcessingLimits,
    inspect_and_validate_parquet,
)


def test_metadata_row_count_mismatch_rejected() -> None:
    tbl = pa.table({"id": list(range(10)), "name": [f"n{i}" for i in range(10)]})
    data = make_parquet_bytes(tbl, row_group_size=5)

    real_pf_cls = pq.ParquetFile

    class LyingMetadata:
        def __init__(self, inner: object) -> None:
            self._inner = inner

        @property
        def num_rows(self) -> int:
            return 999  # lies vs actual 10 rows

        def __getattr__(self, name: str) -> object:
            return getattr(self._inner, name)

    class LyingParquetFile:
        def __init__(self, *args: object, **kwargs: object) -> None:
            self._inner = real_pf_cls(*args, **kwargs)  # type: ignore[arg-type]

        @property
        def metadata(self) -> LyingMetadata:
            return LyingMetadata(self._inner.metadata)

        @property
        def schema_arrow(self) -> pa.Schema:
            return self._inner.schema_arrow

        def iter_batches(self, **kwargs: object) -> object:
            return self._inner.iter_batches(**kwargs)  # type: ignore[arg-type]

    with (
        patch.object(pq, "ParquetFile", LyingParquetFile),
        pytest.raises(ParquetMetadataInvalidError),
    ):
        inspect_and_validate_parquet(io.BytesIO(data), limits=ProcessingLimits(batch_size=4))
