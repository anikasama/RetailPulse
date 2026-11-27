
CREATE TABLE IF NOT EXISTS gold_orders (
    event_id TEXT PRIMARY KEY,
    event_type TEXT,
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    order_status TEXT NOT NULL,
    order_purchase_timestamp TIMESTAMPTZ,
    order_approved_at TIMESTAMPTZ,
    order_delivered_carrier_date TIMESTAMPTZ,
    order_delivered_customer_date TIMESTAMPTZ,
    order_estimated_delivery_date TIMESTAMPTZ,
    simulated_at TIMESTAMPTZ,
    source TEXT,
    delivery_days DOUBLE PRECISION,
    delivery_performance TEXT
);

CREATE INDEX IF NOT EXISTS idx_gold_orders_order_id
    ON gold_orders(order_id);

CREATE INDEX IF NOT EXISTS idx_gold_orders_status
    ON gold_orders(order_status);

CREATE INDEX IF NOT EXISTS idx_gold_orders_purchase_date
    ON gold_orders(order_purchase_timestamp);

CREATE TABLE IF NOT EXISTS orders_by_status (
    order_status TEXT PRIMARY KEY,
    order_count BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS daily_order_trends (
    order_date DATE PRIMARY KEY,
    order_count BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_performance (
    delivery_performance TEXT PRIMARY KEY,
    order_count BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS business_metrics (
    metric_name TEXT PRIMARY KEY,
    metric_value JSONB
);
