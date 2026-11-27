
"""
Reusable dashboard components for RetailPulse.
"""

import streamlit as st


def render_header():
    st.title("RetailPulse")
    st.caption(
        "Real-Time E-Commerce Data Lakehouse & Analytics Platform"
    )


def render_kpi_cards(metrics):
    """Display the main business metrics."""

    total_orders = metrics.get("total_unique_orders") or 0
    delivered_orders = metrics.get("delivered_orders") or 0
    average_delivery = metrics.get("average_delivery_days")
    late_rate = metrics.get("late_delivery_rate_percent")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Total Orders", f"{total_orders:,}")
    col2.metric("Delivered Orders", f"{delivered_orders:,}")

    col3.metric(
        "Avg. Delivery Time",
        f"{average_delivery:.2f} days"
        if average_delivery is not None else "N/A",
    )

    col4.metric(
        "Late Delivery Rate",
        f"{late_rate:.2f}%"
        if late_rate is not None else "N/A",
    )


def render_section_heading(title, description=None):
    st.subheader(title)

    if description:
        st.caption(description)
