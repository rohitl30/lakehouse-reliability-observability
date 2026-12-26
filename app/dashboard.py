"""Streamlit + Plotly Executive Reliability & Revenue Dashboard."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(
    page_title="Lakehouse Reliability & Observability",
    layout="wide",
)

RESULTS_DIR = Path("results")
EXPORTS_DIR = Path("exports/gold")

st.title("Lakehouse Reliability & Observability Control Plane")
st.caption("6-Pillar Data Quality, Financial Reconciliation Parity, and Batch vs. Real-Time Telemetry")

summary_path = RESULTS_DIR / "benchmark_summary.json"
if not summary_path.exists():
    st.warning("Run `python scripts/run_benchmark.py` first to generate benchmark results.")
    st.stop()

summary = json.loads(summary_path.read_text(encoding="utf-8"))
modes_df = pd.DataFrame(summary["modes"])
matrix_df = pd.DataFrame(summary["reliability_matrix"])
recon_df = pd.DataFrame(summary["reconciliation_ledger"])

selected_mode = st.selectbox(
    "Select Pipeline Mode",
    options=modes_df["mode"].tolist(),
    index=1,
)

row = modes_df[modes_df["mode"] == selected_mode].iloc[0]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Overall Reliability", f"{row['overall_reliability_score']:.2f}%")
c2.metric("Throughput", f"{row['throughput_rec_per_sec']:,.0f} rec/s")
c3.metric("P95 Freshness Lag", f"{row['freshness_lag_p95_sec']:.2f} s")
c4.metric("Quarantine Rate", f"{row['quarantine_rate_pct']:.2f}%")

col_left, col_right = st.columns(2)
with col_left:
    st.subheader("6-Pillar Reliability Matrix")
    fig_pillars = px.bar(
        matrix_df,
        x="pillar",
        y="score_pct",
        color="mode",
        barmode="group",
        range_y=[0, 105],
    )
    st.plotly_chart(fig_pillars, use_container_width=True)

with col_right:
    st.subheader("Reconciliation Parity Ledger")
    st.dataframe(
        recon_df[
            [
                "mode",
                "domain",
                "source_rows",
                "gold_rows",
                "quarantine_rows",
                "deduped_rows",
                "row_variance",
                "amount_variance",
                "parity_pct",
                "is_reconciled",
            ]
        ],
        use_container_width=True,
    )

gold_orders_path = EXPORTS_DIR / "fact_orders.parquet"
if gold_orders_path.exists():
    st.subheader("Clean Gold Fact Orders Sample")
    orders_pdf = pd.read_parquet(gold_orders_path)
    st.dataframe(orders_pdf.head(20), use_container_width=True)
