
"""
RetailPulse - Batch and Streaming Analytics Dashboard.

Displays historical Olist warehouse analytics alongside
simulated streaming event analytics.
"""

import logging

import pandas as pd
import streamlit as st

from dashboard.queries import (
    fetch_business_metrics,
    fetch_orders_by_status,
    fetch_daily_trends,
    fetch_delivery_performance,
    fetch_recent_orders,
    fetch_batch_metrics,
    fetch_batch_orders_by_status,
    fetch_batch_monthly_trends,
    fetch_batch_delivery_performance,
    fetch_top_product_categories,
    fetch_top_customer_states,
    fetch_recent_batch_orders,
)

from dashboard.components import (
    render_header,
    render_section_heading,
    render_kpi_cards,
)


# ==================================================
# PAGE CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="RetailPulse Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("retailpulse.dashboard")


# ==================================================
# SIDEBAR
# ==================================================

with st.sidebar:
    st.title("RetailPulse")
    st.caption("E-Commerce Data Lakehouse & Analytics")

    st.divider()

    st.markdown("### Dashboard Controls")

    if st.button("Refresh Dashboard", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    st.divider()

    st.markdown("**Data Storage**")
    st.caption("Parquet Lakehouse + PostgreSQL")

    st.markdown("**Processing**")
    st.caption("Apache Spark + Redpanda")

    st.markdown("**Architecture**")
    st.caption("Bronze → Silver → Gold")

    st.divider()

    st.caption(
        "Historical batch analytics and simulated streaming analytics."
    )


# ==================================================
# DATA ACCESS
# ==================================================

@st.cache_data(ttl=30)
def load_batch_data():
    return {
        "metrics": fetch_batch_metrics(),
        "status": fetch_batch_orders_by_status(),
        "monthly": fetch_batch_monthly_trends(),
        "delivery": fetch_batch_delivery_performance(),
        "categories": fetch_top_product_categories(),
        "states": fetch_top_customer_states(),
        "recent": fetch_recent_batch_orders(),
    }


@st.cache_data(ttl=30)
def load_streaming_data():
    return {
        "metrics": fetch_business_metrics(),
        "status": fetch_orders_by_status(),
        "daily": fetch_daily_trends(),
        "delivery": fetch_delivery_performance(),
        "recent": fetch_recent_orders(),
    }


# ==================================================
# HELPER FUNCTIONS
# ==================================================

def format_currency(value):
    """Format a monetary value in Indian Rupees."""
    return f"₹{float(value or 0):,.2f}"


# ==================================================
# MAIN DASHBOARD
# ==================================================

render_header()

st.markdown(
    """
    RetailPulse combines historical e-commerce data processing
    with a simulated event-streaming pipeline to demonstrate
    batch and streaming analytics in one platform.
    """
)

st.divider()


# ==================================================
# HISTORICAL BATCH ANALYTICS
# ==================================================

try:
    batch = load_batch_data()
    metrics = batch["metrics"]

    render_section_heading(
        "Historical Batch Analytics",
        "Business insights from the complete Olist historical warehouse.",
    )

    st.caption(
        "Source: Olist historical dataset | "
        "Batch processing: Spark | "
        "Storage: Parquet and PostgreSQL"
    )

    # --------------------------------------------------
    # BATCH KPIs
    # --------------------------------------------------

    k1, k2, k3 = st.columns(3)

    with k1:
        st.metric(
            "Total Orders",
            f"{int(metrics['total_orders']):,}",
        )

    with k2:
        st.metric(
            "Order Items",
            f"{int(metrics['total_items']):,}",
        )

    with k3:
        st.metric(
            "Total Order Payments",
            format_currency(metrics["total_revenue"]),
        )

    k4, k5, k6 = st.columns(3)

    with k4:
        st.metric(
            "Average Order Payment",
            format_currency(metrics["average_order_value"]),
        )

    with k5:
        st.metric(
            "Average Review Score",
            f"{float(metrics['average_review_score']):.2f} / 5",
        )

    with k6:
        st.metric(
            "Average Delivery Time",
            f"{float(metrics['average_delivery_days']):.2f} days",
        )

    st.divider()

    # --------------------------------------------------
    # ORDER ANALYTICS
    # --------------------------------------------------

    render_section_heading(
        "Historical Order Analytics",
        "Order distribution and monthly purchasing activity.",
    )

    col1, col2 = st.columns(2, gap="large")

    with col1:
        st.markdown("#### Orders by Status")

        status_df = batch["status"]

        if not status_df.empty:
            st.bar_chart(
                status_df,
                x="order_status",
                y="order_count",
                x_label="Order Status",
                y_label="Number of Orders",
                height=340,
            )
        else:
            st.info("No historical order status data available.")

    with col2:
        st.markdown("#### Monthly Order Trends")

        monthly_df = batch["monthly"].copy()

        if not monthly_df.empty:
            monthly_df["order_month"] = pd.to_datetime(
                monthly_df["order_month"],
                errors="coerce",
            )

            monthly_df = monthly_df.dropna(
                subset=["order_month"]
            )

            monthly_df["Month"] = (
                monthly_df["order_month"].dt.strftime("%Y-%m")
            )

            st.line_chart(
                monthly_df,
                x="Month",
                y="order_count",
                x_label="Month",
                y_label="Number of Orders",
                height=340,
            )
        else:
            st.info("No monthly order data available.")

    st.divider()

    # --------------------------------------------------
    # DELIVERY ANALYTICS
    # --------------------------------------------------

    render_section_heading(
        "Historical Delivery Performance",
        "Analyze fulfillment outcomes across historical orders.",
    )

    delivery_df = batch["delivery"]

    if not delivery_df.empty:
        st.bar_chart(
            delivery_df,
            x="delivery_performance",
            y="order_count",
            x_label="Delivery Performance",
            y_label="Number of Orders",
            height=320,
        )
    else:
        st.info("No historical delivery data available.")

    st.divider()

    # --------------------------------------------------
    # PRODUCT AND CUSTOMER ANALYTICS
    # --------------------------------------------------

    render_section_heading(
        "Product and Customer Analytics",
        "Explore product sales and customer distribution.",
    )

    col1, col2 = st.columns(2, gap="large")

    with col1:
        st.markdown("#### Top Product Categories by Sales")

        category_df = batch["categories"].copy()

        if not category_df.empty:
            category_df["total_sales"] = pd.to_numeric(
                category_df["total_sales"],
                errors="coerce",
            )

            category_df = category_df.dropna(
                subset=["category", "total_sales"]
            )

            category_chart = (
                category_df.sort_values(
                    "total_sales",
                    ascending=False,
                )
                .head(10)
                .sort_values("total_sales", ascending=True)
            )

            if not category_chart.empty:
                st.bar_chart(
                    category_chart,
                    x="category",
                    y="total_sales",
                    x_label="Product Category",
                    y_label="Sales Value (₹)",
                    height=400,
                    horizontal=False,
                )

                st.caption(
                    "Top 10 categories by sales. Sales are calculated "
                    "from item price plus freight value."
                )
            else:
                st.info("No valid product sales data available.")
        else:
            st.info("No product category data available.")

    with col2:
        st.markdown("#### Orders by Customer State")

        state_df = batch["states"].copy()

        if not state_df.empty:
            state_df["order_count"] = pd.to_numeric(
                state_df["order_count"],
                errors="coerce",
            )

            state_df = state_df.dropna(
                subset=["state", "order_count"]
            ).sort_values(
                "order_count",
                ascending=True,
            )

            st.bar_chart(
                state_df,
                x="state",
                y="order_count",
                x_label="Customer State",
                y_label="Number of Orders",
                horizontal=True,
                height=400,
            )
        else:
            st.info("No customer state data available.")

    st.divider()

    # --------------------------------------------------
    # RECENT HISTORICAL ORDERS
    # --------------------------------------------------

    render_section_heading(
        "Recent Historical Orders",
        "Latest orders by purchase timestamp in the batch warehouse.",
    )

    recent_batch = batch["recent"]

    if not recent_batch.empty:
        st.dataframe(
            recent_batch,
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("No historical orders available.")

except Exception as error:
    logger.exception("Batch dashboard loading failed.")

    st.error("Unable to load historical batch analytics.")
    st.code(str(error))


# ==================================================
# SIMULATED STREAMING ANALYTICS
# ==================================================

st.divider()

try:
    streaming = load_streaming_data()

    stream_metrics = streaming["metrics"]

    render_section_heading(
        "Simulated Streaming Analytics",
        "Analytics generated from historical Olist events replayed "
        "through Redpanda and Spark Structured Streaming.",
    )

    st.info(
        "Streaming scope: 100 unique events in the verified "
        "dashboard sample. These are simulated historical events, "
        "not live e-commerce transactions or the complete Olist dataset."
    )

    render_kpi_cards(stream_metrics)

    # --------------------------------------------------
    # STREAMING STATUS AND DELIVERY
    # --------------------------------------------------

    col1, col2 = st.columns(2, gap="large")

    with col1:
        st.markdown("#### Streaming Orders by Status")

        stream_status = streaming["status"]

        if not stream_status.empty:
            st.bar_chart(
                stream_status,
                x="order_status",
                y="order_count",
                x_label="Order Status",
                y_label="Number of Orders",
                height=320,
            )
        else:
            st.info("No streaming status data available.")

    with col2:
        st.markdown("#### Streaming Delivery Performance")

        stream_delivery = streaming["delivery"]

        if not stream_delivery.empty:
            st.bar_chart(
                stream_delivery,
                x="delivery_performance",
                y="order_count",
                x_label="Delivery Performance",
                y_label="Number of Orders",
                height=320,
            )
        else:
            st.info("No streaming delivery data available.")

    # --------------------------------------------------
    # RECENT STREAMING EVENTS
    # --------------------------------------------------

    render_section_heading(
        "Recent Streaming Events",
        "Latest records from the streaming Gold analytics table.",
    )

    recent_stream = streaming["recent"]

    if not recent_stream.empty:
        st.dataframe(
            recent_stream,
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("No streaming records available.")

except Exception as error:
    logger.exception("Streaming dashboard loading failed.")

    st.error("Unable to load streaming analytics.")
    st.code(str(error))


# ==================================================
# FOOTER
# ==================================================

st.divider()

st.caption(
    "RetailPulse | Python · Redpanda · Apache Spark · "
    "Parquet · PostgreSQL · Streamlit"
)
