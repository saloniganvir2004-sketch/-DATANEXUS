"""09. Recovery Center — failed pipeline runs, checkpoint state, and deterministic replay."""

import pandas as pd
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import inject_theme, render_hero, render_kpi_card, render_sidebar_footer

inject_theme("09. Recovery Center")
render_hero(
    "09. Recovery Center",
    "Checkpoint-based failure restart, failed batch isolation, and deterministic pipeline health posture",
)

client = DataNexusClient()
try:
    health = client.get_health()
    rec_data = client.get_recovery_overview()
except Exception as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

rh = rec_data["health"]
c1, c2, c3, c4 = st.columns(4)
with c1:
    render_kpi_card("Health Status", rh["health_status"].upper(), f"Score: {rh['health_score']}%", "#10b981")
with c2:
    render_kpi_card("Pending Failed Runs", str(len(rec_data["failed_runs"])), f"Recovered: {rh['recovered_runs']}", "#ef4444")
with c3:
    render_kpi_card("Active Checkpoints", str(rh["active_checkpoints"]), "Persisted in PostgreSQL", "#38bdf8")
with c4:
    render_kpi_card("Quarantined DLQ", str(rh["unprocessed_dlq_records"]), "Isolated bad records", "#f59e0b")

st.subheader("Failed Pipeline Runs & Checkpoint Recovery")
failed_runs = rec_data["failed_runs"]
if failed_runs:
    st.dataframe(pd.DataFrame(failed_runs), use_container_width=True, hide_index=True)
    run_to_recover = st.selectbox("Select Failed Run to Recover", [r["run_id"] for r in failed_runs])
    if st.button("Recover Run from Last Checkpoint", type="primary"):
        with st.spinner(f"Recovering {run_to_recover}..."):
            try:
                res = client.recover_run(run_to_recover)
                st.success(
                    f"Recovered `{run_to_recover}` via `{res['recovery_run_id']}`. "
                    f"Skipped succeeded upstream tasks: {res['skipped_upstream_tasks']}"
                )
            except Exception as exc:
                st.error(f"Recovery failed: {exc}")
else:
    st.success("No unresolved failed runs! You can simulate a failure via fault injection in 02. Pipeline Control.")

st.markdown("---")
tab_ckpt, tab_logs = st.tabs(["Checkpoint States", "Recovery Audit Logs"])
with tab_ckpt:
    if rec_data["checkpoints"]:
        st.dataframe(pd.DataFrame(rec_data["checkpoints"]), use_container_width=True, hide_index=True)
with tab_logs:
    if rec_data["recovery_logs"]:
        st.dataframe(pd.DataFrame(rec_data["recovery_logs"]), use_container_width=True, hide_index=True)
    else:
        st.info("No recovery operations logged yet.")

render_sidebar_footer(health)
