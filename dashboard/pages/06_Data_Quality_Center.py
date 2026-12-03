"""06. Data Quality Center — validation scores, rule breakdowns, DLQ records, and trends."""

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

inject_theme("06. Data Quality Center")
render_hero(
    "06. Data Quality Center",
    "Automated validation checks, schema drift tracking, quality score trends, and quarantined DLQ records",
)

client = DataNexusClient()
try:
    health = client.get_health()
    reports = client.list_quality_reports(limit=30)
    rejected = client.list_rejected_records(limit=100)
    dlq_summary = client.get_dlq_summary()
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

b1, b2 = st.columns(2)
with b1:
    if st.button("Run Lakehouse Quality Audit Now", type="primary"):
        with st.spinner("Running quality checks across Bronze & Silver..."):
            try:
                res = client.run_quality_audit()
                st.success(
                    f"Audit `{res['run_id']}` completed (quality_score={res['quality_score']}%)."
                )
                reports = client.list_quality_reports(limit=30)
                rejected = client.list_rejected_records(limit=100)
                dlq_summary = client.get_dlq_summary()
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Audit failed: {exc}")
with b2:
    if st.button("Run Safe DLQ Replay (orders)"):
        with st.spinner("Re-validating quarantined DLQ records safely..."):
            try:
                rep_res = client.replay_dlq(dataset_name="orders")
                st.success(
                    f"Inspected {rep_res['inspected']} DLQ rows -> "
                    f"Loaded: {rep_res['remediated_and_loaded']}, "
                    f"Deduped (already in Bronze): {rep_res['already_present_deduped']}, "
                    f"Remained quarantined (invalid): {rep_res['still_invalid_quarantined']}."
                )
                rejected = client.list_rejected_records(limit=100)
                dlq_summary = client.get_dlq_summary()
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"DLQ replay failed: {exc}")

rep_df = pd.DataFrame(reports)
if not rep_df.empty:
    latest = reports[0]
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        render_kpi_card(
            "Latest Quality Score",
            f"{latest['quality_score']}%",
            f"{latest['layer']}.{latest['dataset_name']}",
            "#10b981",
        )
    with c2:
        render_kpi_card(
            "Total Records Checked",
            f"{latest['total_records']:,}",
            f"Passed: {latest['passed_records']:,}",
            "#38bdf8",
        )
    with c3:
        render_kpi_card(
            "Latest Rejected Rows",
            f"{latest['rejected_records']:,}",
            "Isolated to DLQ",
            "#ef4444",
        )
    with c4:
        render_kpi_card(
            "Unprocessed DLQ Rows",
            f"{dlq_summary['unprocessed_count']:,}",
            f"Reprocessed: {dlq_summary['reprocessed_count']:,}",
            "#f59e0b",
        )

    col_trend, col_checks = st.columns(2)
    with col_trend:
        st.subheader("Data Quality Score Trend")
        fig = px.line(
            rep_df.iloc[::-1],
            x="report_id",
            y="quality_score",
            color="dataset_name",
            markers=True,
        )
        fig.update_layout(xaxis_tickangle=-30, yaxis_range=[0, 105])
        st.plotly_chart(style_plotly(fig), use_container_width=True)

    with col_checks:
        st.subheader(f"Rule Checks Breakdown ({latest['report_id']})")
        checks_df = pd.DataFrame(latest["checks"])
        if not checks_df.empty:
            st.dataframe(checks_df, use_container_width=True, hide_index=True)

    st.subheader("Quality Validation Reports")
    st.dataframe(
        rep_df[
            [
                "report_id",
                "dataset_name",
                "layer",
                "total_records",
                "passed_records",
                "rejected_records",
                "quality_score",
                "created_at",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )
else:
    st.info("No data quality reports recorded yet.")

st.subheader("DLQ Quarantine Breakdown & Records")
if dlq_summary["breakdown"]:
    st.dataframe(
        pd.DataFrame(dlq_summary["breakdown"]),
        use_container_width=True,
        hide_index=True,
    )
if rejected:
    rej_df = pd.DataFrame(rejected)
    st.dataframe(
        rej_df[
            [
                "id",
                "report_id",
                "dataset_name",
                "rule_name",
                "reason",
                "reprocessed",
                "raw_payload",
                "created_at",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )
else:
    st.info("No quarantined records currently stored.")

render_sidebar_footer(health)
