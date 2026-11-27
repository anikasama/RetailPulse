
"""Tests for RetailPulse batch ingestion utilities."""

import pandas as pd
import pytest

from ingestion.data_loader import (
    validate_source_directory,
    read_csv_in_chunks,
)


def test_validate_source_directory_rejects_missing_directory(
    tmp_path,
):
    """Missing source directory should raise an error."""

    missing_dir = tmp_path / "missing"

    with pytest.raises(FileNotFoundError):
        validate_source_directory(missing_dir)


def test_validate_source_directory_rejects_file_path(
    tmp_path,
):
    """A file cannot be used as a source directory."""

    file_path = tmp_path / "source.txt"
    file_path.write_text("test", encoding="utf-8")

    with pytest.raises(NotADirectoryError):
        validate_source_directory(file_path)


def test_read_csv_in_chunks_returns_correct_rows(
    tmp_path,
):
    """CSV data should be returned in configured chunks."""

    csv_file = tmp_path / "sample.csv"

    pd.DataFrame({
        "order_id": ["O1", "O2", "O3", "O4", "O5"],
        "status": ["delivered", "shipped", "created", "paid", "cancelled"],
    }).to_csv(csv_file, index=False)

    chunks = list(
        read_csv_in_chunks(csv_file, chunk_size=2)
    )

    assert len(chunks) == 3
    assert [len(chunk) for chunk in chunks] == [2, 2, 1]

    combined = pd.concat(chunks, ignore_index=True)

    assert len(combined) == 5
    assert combined["order_id"].tolist() == [
        "O1", "O2", "O3", "O4", "O5"
    ]


def test_read_csv_in_chunks_rejects_invalid_chunk_size(
    tmp_path,
):
    """Chunk size must be positive."""

    csv_file = tmp_path / "sample.csv"
    csv_file.write_text("order_id\nO1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="greater than zero"):
        list(read_csv_in_chunks(csv_file, chunk_size=0))
