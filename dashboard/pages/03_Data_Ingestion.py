"""03. Data Ingestion — upload datasets, multi-source connectors, schema inspection, and history."""

import httpx
import pandas as pd
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import inject_theme, render_hero, render_sidebar_footer

inject_theme("03. Data Ingestion")
render_hero(
    "03. Data Ingestion",
    "Multi-source CSV, JSON, PostgreSQL & REST ingestion with schema evolution and watermark checkpoints",
)

client = DataNexusClient()
try:
    health = client.get_health()
    samples = client.list_samples()
    batches = client.list_batches(limit=30)
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

col_up, col_conn = st.columns(2)
with col_up:
    st.subheader("Upload & Ingest Dataset (CSV / JSON)")
    uploaded = st.file_uploader(
        "Choose a CSV or JSON file", type=["csv", "json", "ndjson", "jsonl"]
    )
    up_ds_name = st.text_input("Target Bronze Dataset Name", value="custom_dataset")
    up_mode = st.selectbox("Ingestion Mode", ["batch", "incremental"], key="up_mode")
    up_wm = st.text_input("Watermark Column (optional)", value="", key="up_wm")
    if st.button("Upload & Ingest to Bronze", type="primary"):
        if uploaded is None:
            st.warning("Select a file to upload first.")
        else:
            with st.spinner("Uploading and ingesting..."):
                try:
                    res = client.upload_dataset(
                        filename=uploaded.name,
                        file_bytes=uploaded.getvalue(),
                        dataset_name=up_ds_name,
                        mode=up_mode,
                        watermark_column=up_wm,
                    )
                    st.success(
                        f"Ingested `{res['ingestion']['records_ingested']}` records into "
                        f"`bronze.{up_ds_name}` (schema v{res['ingestion']['schema_version']})."
                    )
                except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                    st.error(f"Upload failed: {exc}")

with col_conn:
    st.subheader("Trigger Multi-Source Connector")
    src_type = st.selectbox("Source Type", ["csv", "json", "postgres", "rest_api"])
    all_files = [f["name"] for f in samples["raw_samples"] + samples["uploads"]]
    if src_type in {"csv", "json"}:
        default_target = all_files[0] if all_files else "orders_batch.csv"
        src_target = st.selectbox(
            "Available Sample/Uploaded Files", all_files or [default_target]
        )
    elif src_type == "postgres":
        src_target = st.text_input("Source PostgreSQL Table", value="bronze_orders")
    else:
        src_target = st.text_input(
            "REST API Endpoint URL", value="http://127.0.0.1:8000/api/v1/pipelines"
        )

    ds_name = st.text_input("Bronze Target Name", value="orders", key="conn_ds")
    conn_mode = st.selectbox("Mode", ["batch", "incremental"], key="conn_mode")
    wm_col = st.text_input(
        "Watermark Column (optional)", value="order_timestamp", key="conn_wm"
    )

    if st.button("Run Connector Ingestion"):
        with st.spinner("Running connector..."):
            try:
                res = client.run_ingestion(
                    {
                        "source_type": src_type,
                        "source_target": src_target,
                        "dataset_name": ds_name,
                        "mode": conn_mode,
                        "watermark_column": wm_col or None,
                    }
                )
                st.success(
                    f"Batch `{res['batch_id']}`: read={res['records_read']}, "
                    f"ingested={res['records_ingested']}, duplicates_skipped={res['duplicates_skipped']}."
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Connector ingestion failed: {exc}")

st.markdown("---")
st.subheader("Ingestion History & Detected Schemas")
if batches:
    bdf = pd.DataFrame(batches)
    st.dataframe(
        bdf[
            [
                "batch_id",
                "dataset_name",
                "source_type",
                "mode",
                "schema_version",
                "records_read",
                "records_ingested",
                "duplicates_skipped",
                "watermark_value",
                "created_at",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )
    selected_batch = st.selectbox(
        "Inspect Inferred Schema for Batch", bdf["batch_id"].tolist()
    )
    schema_row = next(b for b in batches if b["batch_id"] == selected_batch)
    st.json(schema_row["schema_json"])
else:
    st.info("No ingestion batches recorded yet.")

render_sidebar_footer(health)
