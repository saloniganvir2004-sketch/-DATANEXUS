"""08. Lineage Explorer — end-to-end Source -> Bronze -> Silver -> Gold dependency graph."""

import httpx
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.client import DataNexusClient
from dashboard.theme import (
    inject_theme,
    render_hero,
    render_sidebar_footer,
    style_plotly,
)

inject_theme("08. Lineage Explorer")
render_hero(
    "08. Lineage Explorer",
    "Programmatic source-to-gold dataset lineage, transformation mappings, and impact analysis",
)

client = DataNexusClient()
try:
    health = client.get_health()
    graph = client.get_lineage_graph()
except (httpx.HTTPError, RuntimeError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

nodes = graph.get("nodes", [])
edges = graph.get("edges", [])

if not edges:
    st.info(
        "No lineage edges recorded yet. Run a pipeline to populate lineage telemetry."
    )
    render_sidebar_footer(health)
    st.stop()

layer_colors = {
    "source": "#f59e0b",
    "bronze": "#fb923c",
    "silver": "#38bdf8",
    "gold": "#10b981",
}
node_ids = [n["id"] for n in nodes]
node_index = {nid: idx for idx, nid in enumerate(node_ids)}
node_colors = [layer_colors.get(n["layer"], "#94a3b8") for n in nodes]

fig = go.Figure(
    data=[
        go.Sankey(
            node={
                "pad": 18,
                "thickness": 20,
                "line": {"color": "#1e293b", "width": 1},
                "label": node_ids,
                "color": node_colors,
            },
            link={
                "source": [
                    node_index[e["source"]]
                    for e in edges
                    if e["source"] in node_index and e["target"] in node_index
                ],
                "target": [
                    node_index[e["target"]]
                    for e in edges
                    if e["source"] in node_index and e["target"] in node_index
                ],
                "value": [
                    1
                    for e in edges
                    if e["source"] in node_index and e["target"] in node_index
                ],
                "label": [
                    e["transformation_name"]
                    for e in edges
                    if e["source"] in node_index and e["target"] in node_index
                ],
            },
        )
    ]
)
fig.update_layout(title_text="End-to-End Lakehouse Data Lineage Flow")
st.plotly_chart(style_plotly(fig, height=430), use_container_width=True)

col_imp, col_tbl = st.columns([1, 1.5])
with col_imp:
    st.subheader("Upstream / Downstream Impact Analysis")
    chosen_asset = st.selectbox("Select Asset", node_ids)
    if chosen_asset:
        impact = client.get_asset_impact(chosen_asset)
        st.write("**Upstream Sources:**", impact["upstream"] or ["None (Root Source)"])
        st.write(
            "**Downstream Dependents:**", impact["downstream"] or ["None (Leaf Mart)"]
        )

with col_tbl:
    st.subheader("Transformation Edge Registry")
    edf = pd.DataFrame(edges)[
        [
            "source",
            "source_layer",
            "target",
            "target_layer",
            "transformation_name",
            "transformation_type",
        ]
    ]
    st.dataframe(edf, use_container_width=True, hide_index=True)

render_sidebar_footer(health)
