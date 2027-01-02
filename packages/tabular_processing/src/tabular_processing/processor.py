"""Unified public entrypoints for tabular CSV and Parquet processing (TASK 2.3)."""

from tabular_processing.csv_processor import process_csv_to_parquet
from tabular_processing.parquet_processor import inspect_and_validate_parquet

__all__ = [
    "inspect_and_validate_parquet",
    "process_csv_to_parquet",
]
