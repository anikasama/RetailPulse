
"""Tests for RetailPulse transformation utilities."""

import pandas as pd
import pytest

from processing.transformations import (
    standardize_text_columns,
    normalize_order_status,
    convert_timestamp_columns,
    remove_duplicate_events,
    calculate_delivery_days,
    classify_delivery_performance,
)


def test_standardize_text_columns():
    df = pd.DataFrame({
        "order_status": [" delivered ", " shipped "]
    })

    result = standardize_text_columns(df, ["order_status"])

    assert result["order_status"].tolist() == [
        "delivered",
        "shipped",
    ]


def test_normalize_order_status():
    df = pd.DataFrame({
        "order_status": [" DELIVERED ", "Shipped"]
    })

    result = normalize_order_status(df)

    assert result["order_status"].tolist() == [
        "delivered",
        "shipped",
    ]


def test_normalize_order_status_requires_column():
    with pytest.raises(ValueError, match="order_status"):
        normalize_order_status(pd.DataFrame())


def test_convert_timestamp_columns():
    df = pd.DataFrame({
        "order_purchase_timestamp": [
            "2024-01-01",
            "invalid",
        ]
    })

    result = convert_timestamp_columns(df)

    timestamp_column = result["order_purchase_timestamp"]
    dtype = timestamp_column.dtype

    assert isinstance(dtype, pd.DatetimeTZDtype)
    assert str(dtype.tz) == "UTC"
    assert pd.notna(timestamp_column.iloc[0])
    assert pd.isna(timestamp_column.iloc[1])


def test_remove_duplicate_events():
    df = pd.DataFrame({
        "event_id": ["E1", "E1", "E2"],
        "order_id": ["O1", "O1", "O2"],
    })

    result = remove_duplicate_events(df)

    assert len(result) == 2
    assert result["event_id"].tolist() == ["E1", "E2"]


def test_remove_duplicate_events_requires_column():
    with pytest.raises(ValueError, match="event_id"):
        remove_duplicate_events(pd.DataFrame())


def test_calculate_delivery_days():
    df = pd.DataFrame({
        "order_purchase_timestamp": [
            "2024-01-01",
            "2024-01-01",
        ],
        "order_delivered_customer_date": [
            "2024-01-04",
            None,
        ],
    })

    result = calculate_delivery_days(df)

    assert result["delivery_days"].iloc[0] == 3.0
    assert pd.isna(result["delivery_days"].iloc[1])


def test_calculate_delivery_days_requires_columns():
    with pytest.raises(ValueError, match="Missing required columns"):
        calculate_delivery_days(pd.DataFrame())


def test_classify_delivery_performance():
    df = pd.DataFrame({
        "order_status": [
            "delivered",
            "delivered",
            "shipped",
        ],
        "order_delivered_customer_date": [
            "2024-01-04",
            "2024-01-08",
            None,
        ],
        "order_estimated_delivery_date": [
            "2024-01-05",
            "2024-01-06",
            None,
        ],
    })

    result = classify_delivery_performance(df)

    assert result["delivery_performance"].tolist() == [
        "on_time",
        "late",
        "not_applicable",
    ]


def test_classify_delivery_performance_requires_columns():
    with pytest.raises(ValueError, match="Missing required columns"):
        classify_delivery_performance(pd.DataFrame())
