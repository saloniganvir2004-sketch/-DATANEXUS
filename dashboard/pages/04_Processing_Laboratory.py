"""04. Processing Laboratory — PySpark transformations, DuckDB SQL comparisons, and partition pruning."""

import httpx
import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import (
    inject_theme,
    render_hero,
    render_kpi_card,
    render_sidebar_footer,
    style_plotly,
)

inject_theme("04. Processing Laboratory")
render_hero(
    "04. Processing Laboratory",
    "Execute distributed PySpark Silver/Gold jobs, compare DuckDB SQL aggregations, and test partition pruning",
)

client = DataNexusClient()
try:
    health = client.get_health()
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

col_spark, col_sql, col_prune = st.columns(3)

with col_spark:
    st.subheader("PySpark Lakehouse ETL")
    st.caption(
        "Runs PySpark cleaning, window deduplication, partitioned Silver Parquet, and Gold mart joins."
    )
    if st.button("Run PySpark Silver + Gold", type="primary"):
        with st.spinner("Running PySpark transformations..."):
            try:
                res = client.run_spark_etl()
                st.session_state["last_spark_lab"] = res
                st.success(
                    f"Silver: {res['silver']['output_rows']} rows ({res['silver']['duration_ms']} ms) | "
                    f"Gold: {res['gold']['duration_ms']} ms"
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Spark ETL error: {exc}")

with col_sql:
    st.subheader("DuckDB SQL Aggregation")
    st.caption(
        "Runs columnar SQL query directly against Silver Hive-partitioned Parquet files."
    )
    if st.button("Run DuckDB SQL Benchmark"):
        with st.spinner("Executing DuckDB SQL..."):
            try:
                res = client.run_sql_comparison()
                st.session_state["last_sql_lab"] = res
                st.success(
                    f"Scanned {res['rows_scanned']:,} rows in {res['duration_ms']} ms."
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"SQL error: {exc}")

with col_prune:
    st.subheader("Partition Pruning Lab")
    st.caption(
        "Compares selective date-filter latency on partitioned vs unpartitioned Parquet."
    )
    if st.button("Run Partition Pruning Test"):
        with st.spinner("Testing partition pruning..."):
            try:
                res = client.run_partition_pruning()
                st.session_state["last_prune_lab"] = res
                st.success(
                    f"Speedup: {res['speedup_factor']}x (pruned {res['files_pruned']} partitions)"
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Pruning error: {exc}")

if "last_spark_lab" in st.session_state:
    st.markdown("---")
    st.subheader("Latest PySpark Execution Metrics")
    st.json(st.session_state["last_spark_lab"])

if "last_sql_lab" in st.session_state:
    st.markdown("---")
    sql_res = st.session_state["last_sql_lab"]
    st.subheader(
        f"DuckDB SQL Aggregation Results ({sql_res['duration_ms']} ms, {sql_res['throughput_rps']:,.0f} rows/s)"
    )
    sql_df = pd.DataFrame(sql_res["results"])
    c_tbl, c_cht = st.columns([1, 1.2])
    with c_tbl:
        st.dataframe(sql_df, use_container_width=True, hide_index=True)
    with c_cht:
        if not sql_df.empty:
            fig = px.bar(
                sql_df,
                x="status",
                y="total_revenue",
                color="status",
                title="Revenue by Order Status",
            )
            st.plotly_chart(style_plotly(fig), use_container_width=True)

if "last_prune_lab" in st.session_state:
    st.markdown("---")
    pr = st.session_state["last_prune_lab"]
    st.subheader("Partition Pruning Experiment Results")
    p1, p2, p3, p4 = st.columns(4)
    with p1:
        render_kpi_card(
            "Partitioned Scan",
            f"{pr['partitioned_scan_ms']} ms",
            f"Filter: {pr['filter_value']}",
            "#10b981",
        )
    with p2:
        render_kpi_card(
            "Unpartitioned Scan",
            f"{pr['unpartitioned_scan_ms']} ms",
            f"Total rows: {pr['total_rows']:,}",
            "#f59e0b",
        )
    with p3:
        render_kpi_card(
            "Speedup Factor",
            f"{pr['speedup_factor']}x",
            f"Matched rows: {pr['matched_rows']:,}",
            "#38bdf8",
        )
    with p4:
        render_kpi_card(
            "Partitions Pruned",
            str(pr["files_pruned"]),
            f"Out of {pr['total_partitions']} partitions",
            "#818cf8",
        )

render_sidebar_footer(health)
