"""DATANEXUS Enterprise Dashboard Entrypoint."""

import httpx
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import (
    inject_theme,
    render_hero,
    render_kpi_card,
    render_sidebar_footer,
)

inject_theme("Platform Overview")
render_hero(
    "DATANEXUS — Autonomous Data Engineering Platform",
    "Distributed PySpark Processing, Lakehouse Storage (Bronze / Silver / Gold), Data Quality & Checkpoint Recovery",
    badge_text="Version 1.0 Core Platform",
)

client = DataNexusClient()
health: dict | None = None
overview: dict | None = None

try:
    health = client.get_health()
    overview = client.get_overview()
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Unable to reach DATANEXUS FastAPI backend at `{client.base_url}`: {exc}")
    st.stop()

kpis = overview["kpis"]
c1, c2, c3, c4 = st.columns(4)
with c1:
    render_kpi_card(
        "Platform Health",
        health["platform_health"]["health_status"].upper(),
        f"Score: {health['platform_health']['health_score']}%",
        accent="#10b981",
    )
with c2:
    render_kpi_card(
        "Records Processed",
        f"{kpis['records_processed']:,}",
        f"Rejected to DLQ: {kpis['records_rejected']:,}",
        accent="#38bdf8",
    )
with c3:
    render_kpi_card(
        "Avg Data Quality",
        f"{kpis['avg_quality_score']}%",
        f"Success Rate: {kpis['success_rate_pct']}%",
        accent="#818cf8",
    )
with c4:
    render_kpi_card(
        "Lakehouse Assets",
        str(kpis["lakehouse_assets_count"]),
        f"Footprint: {kpis['lakehouse_total_bytes'] / 1024:.1f} KB",
        accent="#f59e0b",
    )

col_left, col_right = st.columns([1.2, 1])
with col_left:
    st.subheader("Version 1.0 Implemented Capabilities")
    for item in health["roadmap"]["v1_implemented"]:
        st.markdown(f"- ✅ {item}")

with col_right:
    st.subheader("Roadmap Modules (Planned / Docker Profile)")
    for item in health["roadmap"]["v2_planned"]:
        st.markdown(f"- 🟦 **v2.0 Planned:** {item}")
    for item in health["roadmap"]["v3_planned"]:
        st.markdown(f"- 🟪 **v3.0 Planned:** {item}")

st.info(
    "Use the left sidebar navigation to access all 10 operational modules: "
    "**01 Command Center** through **10 Performance Observatory**."
)

render_sidebar_footer(health)
