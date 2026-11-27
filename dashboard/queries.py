
"""
RetailPulse - Dashboard Database Queries.

Provides separate queries for:
1. Historical batch warehouse analytics.
2. Simulated streaming analytics.
"""

import pandas as pd

from database.connection import get_connection


def fetch_dataframe(query, params=None):
    """Execute a SELECT query and return a DataFrame."""

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, params or ())
            rows = cursor.fetchall()
            columns = [
                description.name
                for description in cursor.description
            ]

    return pd.DataFrame(rows, columns=columns)


# ==================================================
# STREAMING ANALYTICS
# ==================================================

def fetch_business_metrics():
    query = """
        SELECT metric_name, metric_value
        FROM business_metrics
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()

    return {name: value for name, value in rows}


def fetch_orders_by_status():
    query = """
        SELECT order_status, order_count
        FROM orders_by_status
        ORDER BY order_count DESC
    """

    return fetch_dataframe(query)


def fetch_daily_trends():
    query = """
        SELECT order_date, order_count
        FROM daily_order_trends
        ORDER BY order_date
    """

    return fetch_dataframe(query)


def fetch_delivery_performance():
    query = """
        SELECT delivery_performance, order_count
        FROM delivery_performance
        ORDER BY delivery_performance
    """

    return fetch_dataframe(query)


def fetch_recent_orders(limit=10):
    query = """
        SELECT
            order_id,
            customer_id,
            order_status,
            order_purchase_timestamp,
            delivery_days,
            delivery_performance
        FROM gold_orders
        ORDER BY simulated_at DESC NULLS LAST
        LIMIT %s
    """

    return fetch_dataframe(query, (limit,))


# ==================================================
# BATCH WAREHOUSE ANALYTICS
# ==================================================

def fetch_batch_metrics():
    """Fetch KPIs from the complete historical warehouse."""

    query = """
        SELECT
            (SELECT COUNT(*)
             FROM batch_fact_orders) AS total_orders,

            (SELECT COUNT(*)
             FROM batch_fact_order_items) AS total_items,

            (SELECT COALESCE(SUM(total_payment), 0)
             FROM batch_fact_orders) AS total_revenue,

            (SELECT COALESCE(AVG(total_payment), 0)
             FROM batch_fact_orders
             WHERE total_payment IS NOT NULL) AS average_order_value,

            (SELECT COALESCE(AVG(average_review_score), 0)
             FROM batch_fact_orders
             WHERE average_review_score IS NOT NULL) AS average_review_score,

            (SELECT COALESCE(AVG(delivery_days), 0)
             FROM batch_fact_orders
             WHERE delivery_days IS NOT NULL) AS average_delivery_days
    """

    return fetch_dataframe(query).iloc[0].to_dict()


def fetch_batch_orders_by_status():
    query = """
        SELECT
            order_status,
            COUNT(*) AS order_count
        FROM batch_fact_orders
        GROUP BY order_status
        ORDER BY order_count DESC
    """

    return fetch_dataframe(query)


def fetch_batch_monthly_trends():
    query = """
        SELECT
            DATE_TRUNC(
                'month',
                order_purchase_timestamp
            )::date AS order_month,
            COUNT(*) AS order_count
        FROM batch_fact_orders
        WHERE order_purchase_timestamp IS NOT NULL
        GROUP BY DATE_TRUNC(
            'month',
            order_purchase_timestamp
        )
        ORDER BY order_month
    """

    return fetch_dataframe(query)


def fetch_batch_delivery_performance():
    query = """
        SELECT
            COALESCE(
                delivery_performance,
                'Unknown'
            ) AS delivery_performance,
            COUNT(*) AS order_count
        FROM batch_fact_orders
        GROUP BY delivery_performance
        ORDER BY order_count DESC
    """

    return fetch_dataframe(query)


def fetch_top_product_categories(limit=10):
    query = """
        SELECT
            COALESCE(
                p.product_category_name_english,
                p.product_category_name,
                'Unknown'
            ) AS category,
            SUM(i.item_total_value) AS total_sales,
            COUNT(*) AS items_sold
        FROM batch_fact_order_items i
        JOIN batch_dim_products p
            ON i.product_id = p.product_id
        GROUP BY
            COALESCE(
                p.product_category_name_english,
                p.product_category_name,
                'Unknown'
            )
        ORDER BY total_sales DESC
        LIMIT %s
    """

    return fetch_dataframe(query, (limit,))


def fetch_top_customer_states(limit=10):
    query = """
        SELECT
            c.customer_state AS state,
            COUNT(*) AS order_count
        FROM batch_fact_orders o
        JOIN batch_dim_customers c
            ON o.customer_id = c.customer_id
        GROUP BY c.customer_state
        ORDER BY order_count DESC
        LIMIT %s
    """

    return fetch_dataframe(query, (limit,))


def fetch_recent_batch_orders(limit=10):
    query = """
        SELECT
            order_id,
            customer_id,
            order_status,
            order_purchase_timestamp,
            total_payment,
            delivery_days,
            average_review_score
        FROM batch_fact_orders
        ORDER BY order_purchase_timestamp DESC NULLS LAST
        LIMIT %s
    """

    return fetch_dataframe(query, (limit,))
