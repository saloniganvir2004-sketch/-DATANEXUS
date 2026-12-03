"""02. Pipeline Control — registry, DAG inspection, trigger, backfill, and fault injection."""

import httpx
import pandas as pd
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import inject_theme, render_hero, render_sidebar_footer

inject_theme("02. Pipeline Control")
render_hero(
    "02. Pipeline Control",
    "Execute registered DAG pipelines, run partition backfills, inject faults, and inspect task logs",
)

client = DataNexusClient()
try:
    health = client.get_health()
    pipelines = client.list_pipelines()
    runs = client.list_runs(limit=30)
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

pipe_names = [p["name"] for p in pipelines]
pipe_map = {p["name"]: p for p in pipelines}

col_exec, col_backfill = st.columns([1.3, 1])
with col_exec:
    st.subheader("Run Pipeline DAG")
    selected_pipe = st.selectbox("Select Registered Pipeline", pipe_names)
    pipe_info = pipe_map[selected_pipe]
    st.caption(pipe_info["description"])
    task_names = [t["name"] for t in pipe_info["dag_spec"].get("tasks", [])]
    st.write("**DAG Tasks:**", " -> ".join(task_names))

    fault_task = st.selectbox(
        "Optional Fault Injection (for Recovery Testing)",
        ["None"] + task_names,
        help="Simulate a task crash mid-DAG to verify retry policies and checkpoint recovery.",
    )
    if st.button("Execute Pipeline Now", type="primary"):
        with st.spinner(f"Executing {selected_pipe}..."):
            try:
                res = client.run_pipeline(
                    selected_pipe,
                    trigger_type="fault_injection"
                    if fault_task != "None"
                    else "manual",
                    inject_failure_task=None if fault_task == "None" else fault_task,
                )
                if res["status"] == "success":
                    st.success(
                        f"Run `{res['run_id']}` succeeded in {res['duration_ms']} ms "
                        f"(records_out={res['records_out']})."
                    )
                else:
                    st.warning(
                        f"Run `{res['run_id']}` ended with status `{res['status']}`: {res.get('error_message')}"
                    )
                st.json(res["tasks"])
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Execution failed: {exc}")

with col_backfill:
    st.subheader("Backfill Demonstration")
    bf_pipe = st.selectbox("Backfill Pipeline", pipe_names, key="bf_pipe")
    bf_dates = st.text_input(
        "Target Partitions (comma-separated)", value="2026-11-23,2026-11-24"
    )
    if st.button("Run Partition Backfill"):
        parts = [p.strip() for p in bf_dates.split(",") if p.strip()]
        with st.spinner("Executing backfill runs..."):
            try:
                bf_res = client.backfill_pipeline(bf_pipe, parts)
                st.success(f"Completed {len(bf_res['runs'])} backfill run(s).")
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Backfill error: {exc}")

st.markdown("---")
st.subheader("Execution History & Task Inspector")
if runs:
    runs_df = pd.DataFrame(runs)
    st.dataframe(runs_df, use_container_width=True, hide_index=True)

    run_ids = [r["run_id"] for r in runs]
    selected_run = st.selectbox("Inspect Run Task Breakdown", run_ids)
    if selected_run:
        details = client.get_run_details(selected_run)
        st.dataframe(
            pd.DataFrame(details["tasks"]), use_container_width=True, hide_index=True
        )
else:
    st.info("No pipeline executions recorded yet.")

render_sidebar_footer(health)
