"""
CSV discovery, schema validation and chunked loading
for the RetailPulse ingestion engine.
"""

from pathlib import Path
from typing import Iterator

import pandas as pd

from ingestion.config import DATASETS, DEFAULT_CHUNK_SIZE


def validate_source_directory(source_dir: Path) -> dict:
    """
    Verify that all required CSV files exist and
    their columns match the registered source schemas.
    """

    if not source_dir.exists():
        raise FileNotFoundError(
            f"Source directory does not exist: {source_dir}"
        )

    if not source_dir.is_dir():
        raise NotADirectoryError(
            f"Source path is not a directory: {source_dir}"
        )

    validated_files = {}

    for dataset_name, specification in DATASETS.items():

        filename = specification["filename"]
        file_path = source_dir / filename

        if not file_path.exists():
            raise FileNotFoundError(
                f"Required dataset is missing: {file_path}"
            )

        if file_path.stat().st_size == 0:
            raise ValueError(
                f"Dataset is empty: {file_path}"
            )

        actual_columns = list(
            pd.read_csv(
                file_path,
                nrows=0,
                dtype="string",
                encoding="utf-8",
            ).columns
        )

        expected_columns = specification["columns"]

        if actual_columns != expected_columns:
            raise ValueError(
                f"Schema mismatch in {filename}.\n"
                f"Expected: {expected_columns}\n"
                f"Actual:   {actual_columns}"
            )

        validated_files[dataset_name] = file_path

    return validated_files


def read_csv_in_chunks(
    file_path: Path,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Iterator[pd.DataFrame]:
    """
    Read a CSV file in controlled chunks.

    All source fields are initially read as strings
    to avoid unwanted type inference in the Bronze layer.
    """

    if chunk_size < 1:
        raise ValueError("Chunk size must be greater than zero.")

    reader = pd.read_csv(
        file_path,
        dtype="string",
        chunksize=chunk_size,
        encoding="utf-8",
        keep_default_na=True,
        on_bad_lines="error",
    )

    try:
        yield from reader
    finally:
        reader.close()