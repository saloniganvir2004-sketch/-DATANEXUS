"""10. Performance Observatory — reproducible Spark, DuckDB, Pandas, Partitioning, and Recovery benchmarks."""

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

inject_theme("10. Performance Observatory")
render_hero(
    "10. Performance Observatory",
    "Measured execution benchmarks across Pandas, DuckDB SQL, PySpark, Partition Pruning, Streaming, and Recovery",
)

client = DataNexusClient()
try:
    health = client.get_health()
    bench = client.get_benchmark_results(limit=120)
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

col_btn, col_chk = st.columns([1, 2])
with col_btn:
    include_large = st.checkbox("Include 200k-row Large Scale Test", value=False)
with col_chk:
    if st.button("Execute Reproducible Benchmark Suite Now", type="primary"):
        with st.spinner("Running real benchmarks on Apple Silicon..."):
            try:
                client.run_benchmarks(include_large=include_large)
                st.success(
                    "Benchmark suite completed and persisted to PostgreSQL + JSON."
                )
                bench = client.get_benchmark_results(limit=120)
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Benchmark execution error: {exc}")

results = bench.get("results", [])
meta = bench.get("metadata", {})
if meta.get("environment"):
    env = meta["environment"]
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        render_kpi_card(
            "Architecture",
            str(env.get("machine", "arm64")),
            f"Python {env.get('python_version', '')}",
            "#38bdf8",
        )
    with c2:
        render_kpi_card(
            "CPU / RAM",
            f"{env.get('cpu_count', '?')} cores",
            f"{env.get('total_ram_gb', '?')} GB RAM",
            "#10b981",
        )
    with c3:
        render_kpi_card(
            "Apache Spark",
            str(env.get("spark_version", "4.0.5")),
            "Local cluster mode",
            "#818cf8",
        )
    with c4:
        render_kpi_card(
            "Benchmark Runs", str(len(results)), "Measured locally", "#f59e0b"
        )

if not results:
    st.info(
        "No benchmark results found yet. Click the button above to run the benchmark suite."
    )
    render_sidebar_footer(health)
    st.stop()

bdf = pd.DataFrame(results)
batch_df = bdf[bdf["category"] == "batch_scaling"]
if not batch_df.empty:
    c_dur, c_tps = st.columns(2)
    with c_dur:
        fig1 = px.bar(
            batch_df,
            x="experiment_name",
            y="duration_ms",
            color="engine",
            barmode="group",
            title="Batch Processing Latency by Engine (ms, lower is better)",
        )
        st.plotly_chart(style_plotly(fig1), use_container_width=True)
    with c_tps:
        fig2 = px.bar(
            batch_df,
            x="experiment_name",
            y="throughput_rps",
            color="engine",
            barmode="group",
            title="Processing Throughput by Engine (rows/sec, higher is better)",
        )
        st.plotly_chart(style_plotly(fig2), use_container_width=True)

st.subheader("All Measured Benchmark Records")
st.dataframe(
    bdf[
        [
            "experiment_name",
            "category",
            "engine",
            "dataset_size",
            "duration_ms",
            "throughput_rps",
            "memory_mb",
            "created_at",
        ]
    ],
    use_container_width=True,
    hide_index=True,
)

render_sidebar_footer(health)
