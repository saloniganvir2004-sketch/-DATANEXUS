"""Enterprise dark-mode styling, KPI cards, and Plotly helpers for DATANEXUS."""

import plotly.graph_objects as go
import streamlit as st

CUSTOM_CSS = """
<style>
    .stApp {
        background: radial-gradient(circle at top right, #111c38 0%, #0b1120 45%, #070b14 100%);
        color: #e2e8f0;
    }
    section[data-testid="stSidebar"] {
        background: linear-gradient(180deg, #0f172a 0%, #090e1a 100%);
        border-right: 1px solid rgba(56, 189, 248, 0.14);
    }
    .dn-hero {
        background: linear-gradient(135deg, rgba(15, 23, 42, 0.92), rgba(30, 41, 59, 0.72));
        border: 1px solid rgba(56, 189, 248, 0.24);
        border-radius: 14px;
        padding: 1.25rem 1.5rem;
        margin-bottom: 1.25rem;
        box-shadow: 0 12px 30px rgba(0, 0, 0, 0.35);
    }
    .dn-hero-title {
        font-size: 1.55rem;
        font-weight: 700;
        letter-spacing: -0.02em;
        color: #f8fafc;
        margin: 0;
    }
    .dn-hero-sub {
        color: #94a3b8;
        font-size: 0.92rem;
        margin-top: 0.3rem;
    }
    .dn-kpi-card {
        background: rgba(15, 23, 42, 0.85);
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-top: 3px solid #38bdf8;
        border-radius: 12px;
        padding: 0.95rem 1.1rem;
        margin-bottom: 0.75rem;
    }
    .dn-kpi-label {
        font-size: 0.76rem;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #94a3b8;
        margin-bottom: 0.3rem;
    }
    .dn-kpi-value {
        font-size: 1.55rem;
        font-weight: 700;
        color: #f8fafc;
        line-height: 1.15;
    }
    .dn-kpi-sub {
        font-size: 0.78rem;
        color: #38bdf8;
        margin-top: 0.28rem;
    }
    .dn-badge {
        display: inline-block;
        padding: 0.2rem 0.6rem;
        border-radius: 999px;
        font-size: 0.74rem;
        font-weight: 600;
        letter-spacing: 0.03em;
    }
    .dn-badge-ok { background: rgba(16, 185, 129, 0.16); color: #34d399; border: 1px solid rgba(52, 211, 153, 0.35); }
    .dn-badge-warn { background: rgba(245, 158, 11, 0.16); color: #fbbf24; border: 1px solid rgba(251, 191, 36, 0.35); }
    .dn-badge-err { background: rgba(239, 68, 68, 0.16); color: #f87171; border: 1px solid rgba(248, 113, 113, 0.35); }
    .dn-badge-v2 { background: rgba(99, 102, 241, 0.18); color: #a5b4fc; border: 1px solid rgba(165, 180, 252, 0.35); }
    div[data-testid="stDataFrame"] {
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-radius: 10px;
    }
</style>
"""


def inject_theme(page_title: str = "DATANEXUS") -> None:
    st.set_page_config(
        page_title=f"DATANEXUS | {page_title}",
        page_icon="⚡",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


def render_hero(
    title: str, subtitle: str, badge_text: str = "v1.0 Active Core"
) -> None:
    st.markdown(
        f"""
        <div class="dn-hero">
            <div style="display:flex; justify-content:space-between; align-items:center; gap:1rem;">
                <div>
                    <div class="dn-hero-title">{title}</div>
                    <div class="dn-hero-sub">{subtitle}</div>
                </div>
                <span class="dn-badge dn-badge-ok">{badge_text}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_kpi_card(
    label: str, value: str, subtext: str = "", accent: str = "#38bdf8"
) -> None:
    st.markdown(
        f"""
        <div class="dn-kpi-card" style="border-top-color:{accent};">
            <div class="dn-kpi-label">{label}</div>
            <div class="dn-kpi-value">{value}</div>
            <div class="dn-kpi-sub">{subtext}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def style_plotly(fig: go.Figure, height: int = 340) -> go.Figure:
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(15, 23, 42, 0.55)",
        plot_bgcolor="rgba(15, 23, 42, 0.35)",
        font={"color": "#e2e8f0", "size": 12},
        height=height,
        margin={"l": 35, "r": 20, "t": 42, "b": 35},
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.02,
            "xanchor": "right",
            "x": 1,
        },
    )
    return fig


def render_sidebar_footer(health_data: dict | None = None) -> None:
    with st.sidebar:
        st.markdown("---")
        st.markdown("**DATANEXUS Platform**")
        if health_data:
            db_ok = health_data.get("database", {}).get("connected", False)
            st.caption(
                f"Backend: {'Connected' if db_ok else 'Degraded'} | "
                f"Dialect: {health_data.get('database', {}).get('dialect', 'unknown')}"
            )
            st.caption(f"Spark: {health_data.get('spark', {}).get('master', 'local')}")
            st.caption(
                f"Stream: {health_data.get('streaming', {}).get('mode', 'local')} (v1.0)"
            )
        st.markdown(
            '<span class="dn-badge dn-badge-v2">v2.0/v3.0 Modules Clearly Labelled</span>',
            unsafe_allow_html=True,
        )
