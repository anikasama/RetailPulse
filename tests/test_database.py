
"""Tests for RetailPulse database utilities."""

import pandas as pd
import pytest

from unittest.mock import MagicMock, patch

from database import connection
from database import load_analytics


def test_get_connection_success():
    fake_connection = MagicMock()

    with patch(
        "database.connection.psycopg.connect",
        return_value=fake_connection,
    ) as mock_connect:

        result = connection.get_connection()

    assert result is fake_connection
    mock_connect.assert_called_once()


def test_get_connection_failure():
    import psycopg

    with patch(
        "database.connection.psycopg.connect",
        side_effect=psycopg.OperationalError("Connection failed"),
    ):
        with pytest.raises(psycopg.OperationalError):
            connection.get_connection()


def test_clean_value_handles_missing_values():
    assert load_analytics.clean_value(None) is None
    assert load_analytics.clean_value(float("nan")) is None
    assert load_analytics.clean_value(pd.NA) is None


def test_clean_value_converts_timestamp():
    timestamp = pd.Timestamp("2024-01-01")

    result = load_analytics.clean_value(timestamp)

    assert result == timestamp.to_pydatetime()


def test_read_gold_file_success(tmp_path, monkeypatch):
    gold_dir = tmp_path / "gold"
    gold_dir.mkdir()

    parquet_file = gold_dir / "gold_orders.parquet"
    parquet_file.touch()

    expected_df = pd.DataFrame({
        "order_id": ["O1", "O2"]
    })

    monkeypatch.setattr(
        load_analytics,
        "GOLD_DIR",
        gold_dir,
    )

    with patch(
        "database.load_analytics.pd.read_parquet",
        return_value=expected_df,
    ) as mock_read:

        result = load_analytics.read_gold_file(
            "gold_orders.parquet"
        )

    assert len(result) == 2
    mock_read.assert_called_once_with(parquet_file)


def test_read_gold_file_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(
        load_analytics,
        "GOLD_DIR",
        tmp_path,
    )

    with pytest.raises(FileNotFoundError, match="Gold file not found"):
        load_analytics.read_gold_file("missing.parquet")


def test_load_table_inserts_records():
    cursor = MagicMock()

    df = pd.DataFrame({
        "order_status": ["delivered", "shipped"],
        "order_count": [10, 5],
    })

    load_analytics.load_table(
        cursor,
        df,
        "orders_by_status",
        ["order_status", "order_count"],
    )

    assert cursor.execute.call_count == 1
    assert cursor.executemany.call_count == 1

    query, records = cursor.executemany.call_args.args

    assert "INSERT INTO orders_by_status" in query
    assert records == [
        ("delivered", 10),
        ("shipped", 5),
    ]


def test_load_table_handles_empty_dataframe():
    cursor = MagicMock()

    df = pd.DataFrame({
        "order_status": [],
        "order_count": [],
    })

    load_analytics.load_table(
        cursor,
        df,
        "orders_by_status",
        ["order_status", "order_count"],
    )

    cursor.execute.assert_called_once()
    cursor.executemany.assert_not_called()


def test_load_gold_orders_inserts_records():
    cursor = MagicMock()

    columns = [
        "event_id",
        "event_type",
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "simulated_at",
        "source",
        "delivery_days",
        "delivery_performance",
    ]

    df = pd.DataFrame([{
        "event_id": "E1",
        "event_type": "order_record",
        "order_id": "O1",
        "customer_id": "C1",
        "order_status": "delivered",
        "order_purchase_timestamp": None,
        "order_approved_at": None,
        "order_delivered_carrier_date": None,
        "order_delivered_customer_date": None,
        "order_estimated_delivery_date": None,
        "simulated_at": None,
        "source": "olist_historical_replay",
        "delivery_days": 3.0,
        "delivery_performance": "on_time",
    }])

    load_analytics.load_gold_orders(cursor, df)

    assert cursor.execute.call_count == 1
    assert cursor.executemany.call_count == 1

    query, records = cursor.executemany.call_args.args

    assert "INSERT INTO gold_orders" in query
    assert len(records) == 1
    assert records[0][0] == "E1"
    assert records[0][2] == "O1"


def test_load_gold_orders_rejects_missing_columns():
    cursor = MagicMock()

    df = pd.DataFrame({
        "event_id": ["E1"],
        "order_id": ["O1"],
    })

    with pytest.raises(
        ValueError,
        match="Gold orders missing required columns",
    ):
        load_analytics.load_gold_orders(cursor, df)

    cursor.executemany.assert_not_called()


def test_load_business_metrics():
    cursor = MagicMock()

    metrics = {
        "total_unique_orders": 100,
        "late_delivery_rate_percent": 7.14,
    }

    load_analytics.load_business_metrics(
        cursor,
        metrics,
    )

    assert cursor.execute.call_count == 1
    assert cursor.executemany.call_count == 1

    query, records = cursor.executemany.call_args.args

    assert "INSERT INTO business_metrics" in query
    assert len(records) == 2
    assert records[0][0] == "total_unique_orders"
    assert records[1][0] == "late_delivery_rate_percent"


def test_load_analytics_rejects_missing_metrics_file(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(
        load_analytics,
        "GOLD_DIR",
        tmp_path,
    )

    with pytest.raises(
        FileNotFoundError,
        match="Business metrics file not found",
    ):
        load_analytics.load_analytics()
