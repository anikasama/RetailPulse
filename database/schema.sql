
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


-- =====================================================
-- BATCH LAKEHOUSE WAREHOUSE
-- Separate from streaming analytics tables
-- =====================================================

CREATE TABLE IF NOT EXISTS batch_dim_customers (
    customer_id TEXT PRIMARY KEY,
    customer_unique_id TEXT,
    customer_zip_code_prefix TEXT,
    customer_city TEXT,
    customer_state TEXT
);

CREATE TABLE IF NOT EXISTS batch_dim_products (
    product_id TEXT PRIMARY KEY,
    product_category_name TEXT,
    product_category_name_english TEXT,
    product_weight_g DOUBLE PRECISION,
    product_length_cm DOUBLE PRECISION,
    product_height_cm DOUBLE PRECISION,
    product_width_cm DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS batch_dim_sellers (
    seller_id TEXT PRIMARY KEY,
    seller_zip_code_prefix TEXT,
    seller_city TEXT,
    seller_state TEXT
);

CREATE TABLE IF NOT EXISTS batch_dim_date (
    date_key INTEGER PRIMARY KEY,
    date DATE UNIQUE NOT NULL,
    year INTEGER,
    quarter INTEGER,
    month INTEGER,
    day INTEGER,
    day_name TEXT
);

CREATE TABLE IF NOT EXISTS batch_fact_orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES batch_dim_customers(customer_id),
    date_key INTEGER REFERENCES batch_dim_date(date_key),
    order_status TEXT,
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    delivery_days INTEGER,
    delivery_performance TEXT,
    total_payment DOUBLE PRECISION,
    payment_count BIGINT,
    max_installments INTEGER,
    average_review_score DOUBLE PRECISION,
    review_count BIGINT
);

CREATE TABLE IF NOT EXISTS batch_fact_order_items (
    order_id TEXT NOT NULL REFERENCES batch_fact_orders(order_id),
    order_item_id INTEGER NOT NULL,
    customer_id TEXT REFERENCES batch_dim_customers(customer_id),
    product_id TEXT NOT NULL REFERENCES batch_dim_products(product_id),
    seller_id TEXT NOT NULL REFERENCES batch_dim_sellers(seller_id),
    date_key INTEGER REFERENCES batch_dim_date(date_key),
    price DOUBLE PRECISION,
    freight_value DOUBLE PRECISION,
    item_total_value DOUBLE PRECISION,
    PRIMARY KEY (order_id, order_item_id)
);

-- Query-performance indexes

CREATE INDEX IF NOT EXISTS idx_batch_orders_customer
    ON batch_fact_orders(customer_id);

CREATE INDEX IF NOT EXISTS idx_batch_orders_date
    ON batch_fact_orders(date_key);

CREATE INDEX IF NOT EXISTS idx_batch_orders_status
    ON batch_fact_orders(order_status);

CREATE INDEX IF NOT EXISTS idx_batch_items_product
    ON batch_fact_order_items(product_id);

CREATE INDEX IF NOT EXISTS idx_batch_items_seller
    ON batch_fact_order_items(seller_id);

CREATE INDEX IF NOT EXISTS idx_batch_items_date
    ON batch_fact_order_items(date_key);
