"""01. Command Center — overall platform health, throughput, quality, and active pipelines."""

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

inject_theme("01. Command Center")
render_hero(
    "01. Command Center",
    "Real-time platform health, pipeline throughput, data quality posture, and audit telemetry",
)

client = DataNexusClient()
try:
    health = client.get_health()
    overview = client.get_overview()
    pipelines = client.list_pipelines()
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend connection error: {exc}")
    st.stop()

kpis = overview["kpis"]
c1, c2, c3, c4, c5 = st.columns(5)
with c1:
    ph = health["platform_health"]
    render_kpi_card(
        "Platform Health",
        f"{ph['health_score']}%",
        f"{ph['health_status'].upper()} | Unresolved: {ph['unresolved_failed_runs']}",
        accent="#10b981" if ph["unresolved_failed_runs"] == 0 else "#f59e0b",
    )
with c2:
    render_kpi_card(
        "Active Pipelines",
        str(kpis["active_pipelines"]),
        f"Runs: {kpis['total_pipeline_runs']} (Hist Fail: {kpis['historical_failed_runs']})",
        accent="#38bdf8",
    )
with c3:
    render_kpi_card(
        "Records Processed",
        f"{kpis['records_processed']:,}",
        f"Avg Duration: {kpis['avg_duration_ms']} ms",
        accent="#6366f1",
    )
with c4:
    render_kpi_card(
        "Data Quality Score",
        f"{kpis['avg_quality_score']}%",
        f"Unprocessed DLQ: {kpis['unprocessed_dlq_records']:,}",
        accent="#f59e0b",
    )
with c5:
    render_kpi_card(
        "Throughput",
        f"{kpis['avg_throughput_rps']:,.1f} r/s",
        f"API RSS: {health['resources']['api_process_rss_mb']} MB",
        accent="#06b6d4",
    )

runs_df = pd.DataFrame(overview["recent_runs"])
col1, col2 = st.columns(2)
with col1:
    st.subheader("Pipeline Execution Duration & Records")
    if not runs_df.empty:
        fig = px.bar(
            runs_df.head(12),
            x="run_id",
            y="duration_ms",
            color="status",
            hover_data=["pipeline_name", "records_out", "quality_score"],
            color_discrete_map={
                "success": "#10b981",
                "recovered": "#38bdf8",
                "failed": "#ef4444",
                "running": "#f59e0b",
            },
        )
        fig.update_layout(xaxis_tickangle=-35)
        st.plotly_chart(style_plotly(fig), use_container_width=True)
    else:
        st.info(
            "No pipeline runs recorded yet. Trigger a pipeline in 02. Pipeline Control."
        )

with col2:
    st.subheader("Pipeline Run Status Distribution")
    if not runs_df.empty:
        status_counts = runs_df["status"].value_counts().reset_index()
        status_counts.columns = ["status", "count"]
        fig2 = px.pie(
            status_counts,
            names="status",
            values="count",
            hole=0.52,
            color="status",
            color_discrete_map={
                "success": "#10b981",
                "recovered": "#38bdf8",
                "failed": "#ef4444",
            },
        )
        st.plotly_chart(style_plotly(fig2), use_container_width=True)
    else:
        st.info("Run history will appear here once pipelines execute.")

st.subheader("Registered Pipelines")
if pipelines:
    st.dataframe(
        pd.DataFrame(pipelines)[
            ["name", "display_name", "version_tag", "schedule_cron", "is_active"]
        ],
        use_container_width=True,
        hide_index=True,
    )

st.subheader("Recent Pipeline Executions & Audit Trail")
tab_runs, tab_audit = st.tabs(["Recent Runs", "Security & Audit Log"])
with tab_runs:
    if not runs_df.empty:
        st.dataframe(runs_df, use_container_width=True, hide_index=True)
with tab_audit:
    audits_df = pd.DataFrame(overview["recent_audits"])
    if not audits_df.empty:
        st.dataframe(audits_df, use_container_width=True, hide_index=True)

render_sidebar_footer(health)
