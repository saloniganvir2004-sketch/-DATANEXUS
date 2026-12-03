"""07. Lakehouse Explorer — browse Bronze, Silver, and Gold datasets, partitions, and schemas."""

import httpx
import pandas as pd
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import (
    inject_theme,
    render_hero,
    render_kpi_card,
    render_sidebar_footer,
)

inject_theme("07. Lakehouse Explorer")
render_hero(
    "07. Lakehouse Explorer",
    "Inspect Bronze (raw), Silver (cleaned/partitioned), and Gold (analytics-ready) Parquet & PostgreSQL assets",
)

client = DataNexusClient()
try:
    health = client.get_health()
    assets = client.list_lakehouse_assets()
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

if not assets:
    st.info(
        "No Lakehouse assets registered yet. Run `ecommerce_lakehouse_etl` in 02. Pipeline Control."
    )
    render_sidebar_footer(health)
    st.stop()

bronze_cnt = sum(1 for a in assets if a["layer"] == "bronze")
silver_cnt = sum(1 for a in assets if a["layer"] == "silver")
gold_cnt = sum(1 for a in assets if a["layer"] == "gold")
total_rows = sum(a["row_count"] for a in assets)

c1, c2, c3, c4 = st.columns(4)
with c1:
    render_kpi_card("Bronze Assets", str(bronze_cnt), "Raw ingested layer", "#f59e0b")
with c2:
    render_kpi_card(
        "Silver Assets", str(silver_cnt), "Cleaned & deduplicated", "#38bdf8"
    )
with c3:
    render_kpi_card("Gold Assets", str(gold_cnt), "Aggregated marts", "#10b981")
with c4:
    render_kpi_card(
        "Total Lakehouse Rows",
        f"{total_rows:,}",
        "Synced Parquet + PostgreSQL",
        "#818cf8",
    )

layer_filter = st.selectbox(
    "Filter by Lakehouse Layer", ["all", "bronze", "silver", "gold"]
)
filtered = (
    assets
    if layer_filter == "all"
    else [a for a in assets if a["layer"] == layer_filter]
)

adf = pd.DataFrame(filtered)
st.dataframe(
    adf[
        [
            "asset_id",
            "layer",
            "dataset_name",
            "storage_format",
            "pg_table_name",
            "row_count",
            "size_bytes",
            "partition_columns",
            "partitions_count",
            "freshness_at",
        ]
    ],
    use_container_width=True,
    hide_index=True,
)

st.markdown("---")
st.subheader("Dataset Inspector & Partition Preview")
asset_choices = [a["asset_id"] for a in filtered]
if asset_choices:
    selected_asset = st.selectbox("Select Dataset to Preview", asset_choices)
    layer_sel, ds_sel = selected_asset.split(".", 1)
    preview = client.preview_lakehouse_asset(layer_sel, ds_sel, limit=50)

    tab_data, tab_schema, tab_parts = st.tabs(
        ["Row Preview", "Schema & Dtypes", "Partitions"]
    )
    with tab_data:
        st.dataframe(
            pd.DataFrame(preview["records"]), use_container_width=True, hide_index=True
        )
    with tab_schema:
        st.json(preview["dtypes"])
    with tab_parts:
        if preview["partitions"]:
            st.write(f"Showing {len(preview['partitions'])} partition(s):")
            st.code("\n".join(preview["partitions"]), language="text")
        else:
            st.info("This asset is stored as an unpartitioned Parquet file.")

render_sidebar_footer(health)
