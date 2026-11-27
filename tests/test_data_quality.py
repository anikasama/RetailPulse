
"""Tests for RetailPulse data-quality utilities."""

import pandas as pd
import pytest

from processing.data_quality import (
    validate_required_columns,
    find_missing_required_records,
    find_invalid_status_records,
    generate_quality_summary,
)


def sample_data():
    return pd.DataFrame({
        "event_id": ["E1", "E2", "E3"],
        "event_type": ["order", "order", "order"],
        "order_id": ["O1", "O2", "O3"],
        "customer_id": ["C1", None, "C3"],
        "order_status": ["delivered", "shipped", "unknown"],
    })


def test_validate_required_columns():
    df = sample_data()

    assert validate_required_columns(df) is True


def test_validate_required_columns_detects_missing():
    df = pd.DataFrame({"order_id": ["O1"]})

    with pytest.raises(ValueError, match="Missing required columns"):
        validate_required_columns(df)


def test_find_missing_required_records():
    df = sample_data()

    result = find_missing_required_records(df)

    assert len(result) == 1
    assert result.iloc[0]["event_id"] == "E2"


def test_find_invalid_status_records():
    df = sample_data()

    result = find_invalid_status_records(df)

    assert len(result) == 1
    assert result.iloc[0]["order_status"] == "unknown"


def test_find_invalid_status_records_without_column():
    df = pd.DataFrame({"order_id": ["O1"]})

    with pytest.raises(ValueError, match="order_status"):
        find_invalid_status_records(df)


def test_generate_quality_summary():
    df = pd.DataFrame({
        "order_id": ["O1", "O1", "O2"],
        "customer_id": ["C1", None, "C2"],
    })

    summary = generate_quality_summary(df)

    assert summary["total_records"] == 3
    assert summary["duplicate_rows"] == 0
    assert summary["missing_values"]["customer_id"] == 1
    assert summary["column_count"] == 2
