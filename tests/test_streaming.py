
"""Tests for RetailPulse streaming utilities."""

import json
import pandas as pd
import pytest

from streaming import event_generator
from streaming.checkpoint_manager import CheckpointManager


def test_normalize_value_handles_missing_values():
    assert event_generator.normalize_value("delivered") == "delivered"
    assert event_generator.normalize_value(None) is None
    assert event_generator.normalize_value(float("nan")) is None


def test_generate_order_event():
    row = {
        "order_id": "ORDER001",
        "customer_id": "CUSTOMER001",
        "order_status": "delivered",
        "order_purchase_timestamp": "2024-01-01",
        "order_approved_at": None,
        "order_delivered_carrier_date": "2024-01-02",
        "order_delivered_customer_date": "2024-01-03",
        "order_estimated_delivery_date": "2024-01-05",
    }

    event = event_generator.generate_order_event(row)

    assert event["event_id"] == "olist-order-ORDER001"
    assert event["event_type"] == "order_record"
    assert event["order_id"] == "ORDER001"
    assert event["customer_id"] == "CUSTOMER001"
    assert event["order_status"] == "delivered"
    assert event["order_approved_at"] is None
    assert event["source"] == "olist_historical_replay"
    assert event["simulated_at"] is not None


def test_replay_orders_publishes_limited_events(
    tmp_path, monkeypatch
):
    csv_file = tmp_path / "orders.csv"

    pd.DataFrame({
        "order_id": ["O001", "O002", "O003"],
        "customer_id": ["C001", "C002", "C003"],
        "order_status": ["delivered", "shipped", "created"],
        "order_purchase_timestamp": [
            "2024-01-01", "2024-01-02", "2024-01-03"
        ],
        "order_approved_at": [None, None, None],
        "order_delivered_carrier_date": [None, None, None],
        "order_delivered_customer_date": [None, None, None],
        "order_estimated_delivery_date": [None, None, None],
    }).to_csv(csv_file, index=False)

    published_events = []

    class FakeProducer:
        def publish_event(self, event):
            published_events.append(event)

        def flush(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(
        event_generator,
        "RetailPulseProducer",
        FakeProducer,
    )

    monkeypatch.setattr(
        event_generator.time,
        "sleep",
        lambda delay: None,
    )

    count = event_generator.replay_orders(
        source_file=csv_file,
        limit=2,
        delay=0,
    )

    assert count == 2
    assert len(published_events) == 2
    assert published_events[0]["order_id"] == "O001"
    assert published_events[1]["order_id"] == "O002"


def test_replay_orders_rejects_missing_file(tmp_path):
    missing_file = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):
        event_generator.replay_orders(missing_file)


def test_replay_orders_rejects_invalid_limit(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text("order_id\nO001\n", encoding="utf-8")

    with pytest.raises(ValueError, match="positive"):
        event_generator.replay_orders(
            csv_file,
            limit=0,
        )


def test_replay_orders_rejects_negative_delay(tmp_path):
    csv_file = tmp_path / "orders.csv"
    csv_file.write_text("order_id\nO001\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Delay"):
        event_generator.replay_orders(
            csv_file,
            delay=-1,
        )


def test_checkpoint_save_and_load(tmp_path):
    manager = CheckpointManager(tmp_path)

    state = {
        "last_event_id": "E100",
        "processed_count": 100,
    }

    saved_path = manager.save("orders", state)

    assert saved_path.exists()
    assert manager.load("orders") == state


def test_checkpoint_load_returns_none_when_missing(tmp_path):
    manager = CheckpointManager(tmp_path)

    assert manager.load("missing") is None


@pytest.mark.parametrize("name", ["", "../invalid", "folder/file"])
def test_checkpoint_rejects_invalid_names(tmp_path, name):
    manager = CheckpointManager(tmp_path)

    with pytest.raises(ValueError, match="filename"):
        manager.save(name, {"count": 1})

    with pytest.raises(ValueError, match="filename"):
        manager.load(name)
