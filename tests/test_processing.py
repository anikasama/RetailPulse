
"""Tests for RetailPulse Silver and Gold processing layers."""

import json

import pandas as pd
import pytest

from processing import silver_layer, gold_layer


def create_silver_input():
    """Create sample events containing valid, duplicate and invalid records."""

    return pd.DataFrame([
        {
            "event_id": "E001",
            "event_type": "order",
            "order_id": "O001",
            "customer_id": "C001",
            "order_status": "delivered",
            "order_purchase_timestamp": "2024-01-01",
            "order_delivered_customer_date": "2024-01-03",
        },
        {
            "event_id": "E001",
            "event_type": "order",
            "order_id": "O001",
            "customer_id": "C001",
            "order_status": "delivered",
            "order_purchase_timestamp": "2024-01-01",
            "order_delivered_customer_date": "2024-01-03",
        },
        {
            "event_id": "E002",
            "event_type": "order",
            "order_id": "O002",
            "customer_id": "C002",
            "order_status": "invalid_status",
            "order_purchase_timestamp": "2024-01-01",
            "order_delivered_customer_date": None,
        },
        {
            "event_id": "E003",
            "event_type": "order",
            "order_id": None,
            "customer_id": "C003",
            "order_status": "shipped",
            "order_purchase_timestamp": "2024-01-01",
            "order_delivered_customer_date": None,
        },
        {
            "event_id": "E004",
            "event_type": "order",
            "order_id": "O004",
            "customer_id": "C004",
            "order_status": "shipped",
            "order_purchase_timestamp": None,
            "order_delivered_customer_date": None,
        },
    ])


def test_silver_processing_cleans_and_deduplicates(
    tmp_path, monkeypatch
):
    """Verify valid events, duplicates and quarantined records."""

    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"

    bronze_dir.mkdir()

    create_silver_input().to_parquet(
        bronze_dir / "events.parquet",
        index=False,
    )

    monkeypatch.setattr(silver_layer, "BRONZE_DIR", bronze_dir)
    monkeypatch.setattr(silver_layer, "SILVER_DIR", silver_dir)

    silver_layer.process_silver()

    result = pd.read_parquet(
        silver_dir / "silver_orders.parquet"
    )

    quarantine = pd.read_parquet(
        silver_dir / "quarantined_events.parquet"
    )

    with open(
        silver_dir / "quality_report.json",
        encoding="utf-8",
    ) as file:
        report = json.load(file)

    assert len(result) == 2
    assert result["event_id"].nunique() == 2

    assert set(result["event_id"]) == {"E001", "E004"}

    assert len(quarantine) == 2
    assert report["total_input_records"] == 5
    assert report["valid_silver_records"] == 2
    assert report["duplicate_events_removed"] == 1
    assert report["invalid_records_quarantined"] == 2


def test_silver_raises_error_without_bronze_files(
    tmp_path, monkeypatch
):
    """Verify missing Bronze input is handled."""

    bronze_dir = tmp_path / "empty_bronze"
    bronze_dir.mkdir()

    monkeypatch.setattr(silver_layer, "BRONZE_DIR", bronze_dir)

    with pytest.raises(FileNotFoundError):
        silver_layer.process_silver()


def test_gold_processing_generates_correct_metrics(
    tmp_path, monkeypatch
):
    """Verify Gold delivery calculations and analytics."""

    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    silver_dir.mkdir()

    sample = pd.DataFrame([
        {
            "event_id": "E001",
            "event_type": "order",
            "order_id": "O001",
            "customer_id": "C001",
            "order_status": "delivered",
            "order_purchase_timestamp": "2024-01-01",
            "order_delivered_customer_date": "2024-01-03",
            "order_estimated_delivery_date": "2024-01-04",
        },
        {
            "event_id": "E002",
            "event_type": "order",
            "order_id": "O002",
            "customer_id": "C002",
            "order_status": "delivered",
            "order_purchase_timestamp": "2024-01-01",
            "order_delivered_customer_date": "2024-01-05",
            "order_estimated_delivery_date": "2024-01-04",
        },
        {
            "event_id": "E003",
            "event_type": "order",
            "order_id": "O003",
            "customer_id": "C003",
            "order_status": "shipped",
            "order_purchase_timestamp": "2024-01-02",
            "order_delivered_customer_date": None,
            "order_estimated_delivery_date": "2024-01-06",
        },
    ])

    silver_file = silver_dir / "silver_orders.parquet"
    sample.to_parquet(silver_file, index=False)

    monkeypatch.setattr(gold_layer, "SILVER_FILE", silver_file)
    monkeypatch.setattr(gold_layer, "GOLD_DIR", gold_dir)

    gold_layer.create_gold_tables()

    gold_orders = pd.read_parquet(
        gold_dir / "gold_orders.parquet"
    )

    with open(
        gold_dir / "business_metrics.json",
        encoding="utf-8",
    ) as file:
        metrics = json.load(file)

    assert len(gold_orders) == 3

    assert metrics["total_unique_orders"] == 3
    assert metrics["delivered_orders"] == 2
    assert metrics["average_delivery_days"] == 3.0
    assert metrics["on_time_orders"] == 1
    assert metrics["late_orders"] == 1
    assert metrics["delivery_records_with_estimate"] == 2
    assert metrics["late_delivery_rate_percent"] == 50.0

    performance = gold_orders.set_index("order_id")[
        "delivery_performance"
    ].to_dict()

    assert performance["O001"] == "on_time"
    assert performance["O002"] == "late"
    assert performance["O003"] == "not_applicable"


def test_gold_raises_error_without_silver_file(
    tmp_path, monkeypatch
):
    """Verify missing Silver input is handled."""

    missing_file = tmp_path / "missing.parquet"

    monkeypatch.setattr(gold_layer, "SILVER_FILE", missing_file)

    with pytest.raises(FileNotFoundError):
        gold_layer.create_gold_tables()


def test_gold_rejects_empty_silver_dataset(
    tmp_path, monkeypatch
):
    """Verify empty Silver datasets are rejected."""

    silver_file = tmp_path / "empty.parquet"

    pd.DataFrame().to_parquet(silver_file, index=False)

    monkeypatch.setattr(gold_layer, "SILVER_FILE", silver_file)

    with pytest.raises(ValueError, match="no records"):
        gold_layer.create_gold_tables()
