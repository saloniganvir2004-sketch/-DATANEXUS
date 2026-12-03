"""05. Streaming Intelligence — local event producer/consumer, offsets, throughput, and DLQ."""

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

inject_theme("05. Streaming Intelligence")
render_hero(
    "05. Streaming Intelligence",
    "Durable local stream queue with event-time windowing, offset checkpoints, and DLQ routing (Kafka broker available in v2.0 Docker profile)",
    badge_text="v1.0 Local Stream Engine",
)

client = DataNexusClient()
try:
    health = client.get_health()
    status = client.get_streaming_status()
except (httpx.HTTPError, RuntimeError, ValueError) as exc:
    st.error(f"Backend error: {exc}")
    st.stop()

c1, c2, c3, c4 = st.columns(4)
with c1:
    render_kpi_card(
        "Topic Total Events",
        f"{status['topic_total_events']:,}",
        status["topic"],
        "#38bdf8",
    )
with c2:
    render_kpi_card(
        "Consumer Offset",
        f"{status['consumer_offset']:,}",
        f"Mode: {status['mode']}",
        "#10b981",
    )
with c3:
    render_kpi_card(
        "Consumer Lag",
        f"{status['consumer_lag']:,}",
        "Pending unconsumed events",
        "#f59e0b",
    )
with c4:
    render_kpi_card(
        "Stream DLQ Events",
        f"{status['dlq_total_events']:,}",
        status["dlq_topic"],
        "#ef4444",
    )

col_prod, col_cons = st.columns(2)
with col_prod:
    st.subheader("Stream Event Producer")
    evt_count = st.slider(
        "Events to Produce", min_value=50, max_value=2000, value=250, step=50
    )
    corrupt_ratio = st.slider(
        "Inject Corrupt Events Ratio",
        min_value=0.0,
        max_value=0.3,
        value=0.05,
        step=0.01,
    )
    if st.button("Produce Event Batch", type="primary"):
        with st.spinner("Publishing telemetry events..."):
            try:
                res = client.produce_stream_events(
                    count=evt_count, inject_corrupt_ratio=corrupt_ratio
                )
                st.success(
                    f"Published {res['published_count']} events (offsets {res['start_offset']}..{res['end_offset']}) "
                    f"at {res['throughput_eps']:,.0f} events/s."
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Producer error: {exc}")

with col_cons:
    st.subheader("Micro-Batch Stream Consumer")
    max_consume = st.number_input(
        "Max Events per Micro-Batch", min_value=50, max_value=5000, value=1000, step=100
    )
    if st.button("Consume & Window Micro-Batch"):
        with st.spinner("Consuming stream micro-batch..."):
            try:
                res = client.consume_stream_events(max_events=int(max_consume))
                st.success(
                    f"Read {res['events_read']} events -> Valid: {res['events_valid']}, "
                    f"DLQ: {res['events_dlq']}, New Offset: {res['checkpoint_offset']}."
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                st.error(f"Consumer error: {exc}")

st.markdown("---")
st.subheader("Streaming Throughput & Processing History")
hist = pd.DataFrame(status["metrics_history"])
if not hist.empty:
    fig = px.line(
        hist.sort_values("id"),
        x="id",
        y="throughput_eps",
        markers=True,
        title="Streaming Throughput (events/sec)",
    )
    st.plotly_chart(style_plotly(fig), use_container_width=True)
    st.dataframe(hist, use_container_width=True, hide_index=True)
else:
    st.info("Produce and consume a micro-batch to record streaming metrics.")

render_sidebar_footer(health)
