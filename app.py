"""
app.py  ─  Karnataka Traffic Intelligence Dashboard (Dash)
────────────────────────────────────────────────────────────────────────────────
Advanced Plotly Dash dashboard with:
  • CYBORG dark theme (dash-bootstrap-components)
  • Live auto-refresh every 60 seconds via dcc.Interval
  • KPI metric cards with colour-coded gauges
  • Interactive Plotly charts: donut, horizontal bar, histogram,
    area timeline, multi-line city trend, scatter
  • 4 tabs: Overview · Segments · 24h Trends · Pipeline
  • City search filter wired to callbacks
  • ETL pipeline trigger button

Run:
    python app.py
    # then open http://localhost:8050
"""

from __future__ import annotations

import json
import sys
import threading
from datetime import datetime
from pathlib import Path

# ── Make sure project root is importable ─────────────────────────────────────
sys.path.insert(0, str(Path(__file__).resolve().parent))

import dash
import dash_bootstrap_components as dbc
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from dash import Input, Output, State, callback, dcc, html
from dash.exceptions import PreventUpdate

# ── Data access ───────────────────────────────────────────────────────────────
from src.data_fetcher import (
    fetch_from_gold,
    fetch_historical_trend,
    fetch_traffic_df,
    gold_to_df,
)

# ── Constants ─────────────────────────────────────────────────────────────────
ACCENT       = "#00d4ff"
ACCENT2      = "#a855f7"
ACCENT3      = "#10b981"
BRONZE_CLR   = "#cd7f32"
SILVER_CLR   = "#c0c0c0"
GOLD_CLR     = "#ffd700"

CONGESTION_COLORS = {
    "Free Flow": "#10b981",
    "Moderate":  "#f59e0b",
    "Heavy":     "#f97316",
    "Gridlock":  "#ef4444",
    "Unknown":   "#6b7280",
}

REFRESH_MS = 60_000    # 60 s auto-refresh

PLOT_LAYOUT = dict(
    paper_bgcolor = "rgba(0,0,0,0)",
    plot_bgcolor  = "rgba(0,0,0,0)",
    font          = dict(family="Inter, sans-serif", color="#cbd5e1"),
    margin        = dict(l=10, r=10, t=30, b=10),
    colorway      = [ACCENT, ACCENT2, ACCENT3, BRONZE_CLR, SILVER_CLR, GOLD_CLR,
                     "#ec4899", "#84cc16", "#06b6d4", "#8b5cf6"],
)


# ─────────────────────────────────────────────────────────────────────────────
# App init
# ─────────────────────────────────────────────────────────────────────────────
app = dash.Dash(
    __name__,
    external_stylesheets=[
        dbc.themes.CYBORG,
        "https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&family=Space+Grotesk:wght@500;600;700&display=swap",
    ],
    title="TrafficIQ · Karnataka",
    meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}],
    suppress_callback_exceptions=True,
)
server = app.server   # expose Flask server for production


# ─────────────────────────────────────────────────────────────────────────────
# Helper: load gold safely
# ─────────────────────────────────────────────────────────────────────────────
def _load_gold() -> dict:
    """
    Return the latest Gold JSON from disk/MinIO.
    Always returns the most recent available data (ignores staleness).
    Returns {} only if no gold file exists at all.
    """
    # First try to get fresh data
    gold = fetch_from_gold(ignore_stale=False)
    if gold is not None:
        return gold
    # Fall back to stale data (always show something)
    gold = fetch_from_gold(ignore_stale=True)
    if gold is not None:
        return gold
    # Last resort: direct file read
    try:
        import json as _json
        from pathlib import Path as _Path
        _f = _Path(__file__).resolve().parent / "buckets" / "gold" / "latest.json"
        if _f.exists():
            with open(_f, encoding="utf-8") as _fh:
                return _json.load(_fh)
    except Exception:
        pass
    return {}


def _is_data_stale(gold: dict) -> bool:
    """Return True if the gold data is older than 2 hours."""
    try:
        from src.data_fetcher import _is_stale
        agg_at = gold.get("_meta", {}).get("aggregated_at", "")
        return _is_stale(agg_at)
    except Exception:
        return False


# Background pipeline runner (non-blocking)
_pipeline_running = False
_pipeline_lock    = threading.Lock()

def _run_pipeline_background():
    """Run the ETL pipeline in a background thread (fire-and-forget)."""
    global _pipeline_running
    with _pipeline_lock:
        if _pipeline_running:
            return
        _pipeline_running = True
    try:
        from etl.agent import run_full_pipeline
        run_full_pipeline()
    except Exception as exc:
        import logging
        logging.getLogger("PipelineBG").warning("Background pipeline failed: %s", exc)
    finally:
        _pipeline_running = False


# ─────────────────────────────────────────────────────────────────────────────
# Reusable components
# ─────────────────────────────────────────────────────────────────────────────
def _kpi_card(title: str, value_id: str, sub_id: str, icon: str,
              color: str = ACCENT, badge_id: str | None = None) -> dbc.Card:
    badge = dbc.Badge("", id=badge_id, pill=True, className="ms-2 align-middle") \
            if badge_id else html.Span()
    return dbc.Card(
        dbc.CardBody([
            html.Div([
                html.Span(icon, className="kpi-icon me-2"),
                html.Span(title, className="kpi-title"),
                badge,
            ], className="d-flex align-items-center mb-2"),
            html.H2(id=value_id, children="—",
                    style={"color": color, "fontFamily": "Space Grotesk", "fontWeight": 700}),
            html.P(id=sub_id, children="—", className="text-muted mb-0 small"),
        ]),
        className="kpi-card h-100",
        style={"border": f"1px solid {color}22", "background": "rgba(255,255,255,0.04)"},
    )


def _section_title(text: str, badge: str = "") -> html.Div:
    return html.Div([
        html.H4(text, className="section-title mb-0"),
        dbc.Badge(badge, color="info", className="ms-2 align-middle") if badge else html.Span(),
    ], className="d-flex align-items-center mb-3 mt-4")


# ─────────────────────────────────────────────────────────────────────────────
# Tabs content
# ─────────────────────────────────────────────────────────────────────────────

def _tab_overview() -> html.Div:
    return html.Div([
        # ── Search ─────────────────────────────────────────────────────────
        dbc.Row(dbc.Col(
            dbc.InputGroup([
                dbc.InputGroupText("🔍"),
                dbc.Input(id="city-search", placeholder="Filter by city…", debounce=True),
                dbc.Button("✕", id="search-clear", outline=True, color="secondary", size="sm"),
            ], className="mb-4"),
        width={"size": 6})),

        # ── KPI row ────────────────────────────────────────────────────────
        dbc.Row([
            dbc.Col(_kpi_card("Congestion Score", "kpi-congestion-val", "kpi-congestion-sub",
                              "📊", ACCENT,  "congestion-badge"), md=3, className="mb-3"),
            dbc.Col(_kpi_card("Avg Speed",        "kpi-speed-val",      "kpi-speed-sub",
                              "⚡", ACCENT2),  md=3, className="mb-3"),
            dbc.Col(_kpi_card("Segments",          "kpi-segs-val",       "kpi-segs-sub",
                              "🗺️", ACCENT3),  md=3, className="mb-3"),
            dbc.Col(_kpi_card("Data Source",       "kpi-source-val",     "kpi-source-sub",
                              "🛢️", GOLD_CLR), md=3, className="mb-3"),
        ], className="g-3"),

        # ── Gauge + donut row ───────────────────────────────────────────────
        dbc.Row([
            dbc.Col(dbc.Card([
                dbc.CardHeader("Network Congestion Gauge"),
                dbc.CardBody(dcc.Graph(id="chart-gauge", config={"displayModeBar": False},
                                       style={"height": "260px"})),
            ], className="chart-card"), md=4, className="mb-3"),

            dbc.Col(dbc.Card([
                dbc.CardHeader("Congestion Distribution"),
                dbc.CardBody(dcc.Graph(id="chart-donut", config={"displayModeBar": False},
                                       style={"height": "260px"})),
            ], className="chart-card"), md=4, className="mb-3"),

            dbc.Col(dbc.Card([
                dbc.CardHeader("Speed Range"),
                dbc.CardBody(dcc.Graph(id="chart-speedbox", config={"displayModeBar": False},
                                       style={"height": "260px"})),
            ], className="chart-card"), md=4, className="mb-3"),
        ]),

        # ── City speed bar ──────────────────────────────────────────────────
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardHeader("Average Speed by City (km/h)"),
            dbc.CardBody(dcc.Graph(id="chart-city-speed", config={"displayModeBar": False},
                                   style={"height": "320px"})),
        ], className="chart-card"), className="mb-3")),

        # ── Speed histogram ─────────────────────────────────────────────────
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardHeader("Speed Distribution Histogram"),
            dbc.CardBody(dcc.Graph(id="chart-histogram", config={"displayModeBar": False},
                                   style={"height": "260px"})),
        ], className="chart-card"), className="mb-3")),
    ])


def _tab_segments() -> html.Div:
    return html.Div([
        dbc.Row([
            dbc.Col(dbc.RadioItems(
                id="seg-toggle",
                options=[
                    {"label": "🐢 Slowest", "value": "slowest"},
                    {"label": "🚀 Fastest", "value": "fastest"},
                    {"label": "🗂 All",     "value": "all"},
                ],
                value="slowest",
                inline=True,
                className="mb-3 seg-radio",
            )),
        ]),
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardBody(dcc.Graph(id="chart-segments", config={"displayModeBar": False},
                                   style={"height": "480px"})),
        ], className="chart-card"), className="mb-3")),
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardHeader("Segment Details"),
            dbc.CardBody(html.Div(id="seg-table-div")),
        ], className="chart-card"), className="mb-3")),
    ])


def _tab_trends() -> html.Div:
    return html.Div([
        dbc.Row([
            dbc.Col(dbc.RadioItems(
                id="trend-hours",
                options=[{"label": f"{h}h", "value": h} for h in [6, 12, 24]],
                value=24, inline=True, className="mb-3 seg-radio",
            ), width="auto"),
        ]),
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardHeader("Network Congestion Score (0 = Free · 100 = Gridlock)"),
            dbc.CardBody(dcc.Graph(id="chart-trend-cong", config={"displayModeBar": False},
                                   style={"height": "280px"})),
        ], className="chart-card"), className="mb-3")),
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardHeader("Network Average Speed (km/h)"),
            dbc.CardBody(dcc.Graph(id="chart-trend-speed", config={"displayModeBar": False},
                                   style={"height": "280px"})),
        ], className="chart-card"), className="mb-3")),
        dbc.Row(dbc.Col(dbc.Card([
            dbc.CardHeader("Per-City Speed Trends (Top 8 cities)"),
            dbc.CardBody(dcc.Graph(id="chart-trend-city", config={"displayModeBar": False},
                                   style={"height": "320px"})),
        ], className="chart-card"), className="mb-3")),
    ])


def _tab_pipeline() -> html.Div:
    return html.Div([
        dbc.Row([
            # ── Pipeline flow diagram ────────────────────────────────────
            dbc.Col(dbc.Card([
                dbc.CardHeader("Medallion ETL Architecture"),
                dbc.CardBody([
                    # Animated flow
                    html.Div([
                        _flow_node("🌐", "API",    "TomTom · NYC Open Data", "node-api"),
                        _flow_arrow(),
                        _flow_node("🥉", "Bronze", "Raw JSON",          "node-bronze", BRONZE_CLR),
                        _flow_arrow(),
                        _flow_node("🥈", "Silver", "Clean CSV",         "node-silver", SILVER_CLR),
                        _flow_arrow(),
                        _flow_node("🥇", "Gold",   "KPI JSON",          "node-gold",   GOLD_CLR),
                        _flow_arrow(),
                        _flow_node("🗄️", "MinIO",  "Object Store",      "node-minio",  ACCENT),
                    ], className="pipeline-flow-row"),

                    html.Hr(),
                    dbc.Row([
                        dbc.Col(dbc.Button(
                            "▶  Run Pipeline",
                            id="btn-run-pipeline", color="success", size="lg", className="w-100",
                        ), md=4),
                        dbc.Col(dbc.Alert(id="pipe-status", color="info",
                                          children="Ready", className="mb-0 py-2"), md=8),
                    ], align="center"),
                ]),
            ], className="chart-card"), md=8, className="mb-3"),

            # ── Storage health panel ─────────────────────────────────────
            dbc.Col(dbc.Card([
                dbc.CardHeader("Storage Health"),
                dbc.CardBody([
                    html.Div(id="storage-health-div"),
                    html.Hr(),
                    dbc.ListGroup([
                        dbc.ListGroupItem([
                            html.Span("🥉 ", style={"fontSize": "1.1rem"}),
                            html.Strong("traffic-bronze"), html.Br(),
                            html.Small("Raw JSON extracts", className="text-muted"),
                        ], style={"background": "transparent"}),
                        dbc.ListGroupItem([
                            html.Span("🥈 ", style={"fontSize": "1.1rem"}),
                            html.Strong("traffic-silver"), html.Br(),
                            html.Small("Cleaned CSV files", className="text-muted"),
                        ], style={"background": "transparent"}),
                        dbc.ListGroupItem([
                            html.Span("🥇 ", style={"fontSize": "1.1rem"}),
                            html.Strong("traffic-gold"), html.Br(),
                            html.Small("KPI JSON + archive", className="text-muted"),
                        ], style={"background": "transparent"}),
                    ], flush=True, className="mb-3"),
                    dbc.Button("Open MinIO Console ↗", href="http://localhost:9001",
                               target="_blank", color="info", outline=True, size="sm",
                               className="w-100"),
                ]),
            ], className="chart-card"), md=4, className="mb-3"),
        ]),
    ])


def _flow_node(emoji: str, title: str, sub: str,
               node_id: str, color: str = "#64748b") -> html.Div:
    return html.Div([
        html.Div(emoji, className="flow-emoji"),
        html.Div(title, className="flow-label", style={"color": color, "fontWeight": 700}),
        html.Div(sub,   className="flow-sub text-muted"),
    ], className="flow-node", id=node_id)


def _flow_arrow() -> html.Div:
    return html.Div("→", className="flow-arrow")


# ─────────────────────────────────────────────────────────────────────────────
# Layout
# ─────────────────────────────────────────────────────────────────────────────
app.layout = dbc.Container([

    # ── Hidden stores ─────────────────────────────────────────────────────
    dcc.Store(id="gold-store"),
    dcc.Store(id="trend-store"),
    dcc.Interval(id="interval", interval=REFRESH_MS, n_intervals=0),

    # ── Header ────────────────────────────────────────────────────────────
    dbc.Row([
        dbc.Col([
            html.Div([
                html.Span("⬡", style={"fontSize": "2rem", "color": ACCENT, "marginRight": "10px"}),
                html.Div([
                    html.H1("TrafficIQ",
                            style={"fontFamily": "Space Grotesk", "fontWeight": 700,
                                   "fontSize": "1.8rem", "margin": 0, "color": ACCENT}),
                    html.P("Karnataka Traffic Intelligence Platform",
                           className="mb-0 text-muted", style={"fontSize": "0.8rem"}),
                ]),
            ], className="d-flex align-items-center"),
        ], md=5),
        dbc.Col([
            html.Div(id="header-status", className="d-flex align-items-center justify-content-end gap-3"),
        ], md=7, className="d-flex align-items-center justify-content-end"),
    ], className="py-3 mb-2 border-bottom",
       style={"borderColor": f"{ACCENT}33 !important"}),

    # ── Tabs ──────────────────────────────────────────────────────────────
    dbc.Tabs([
        dbc.Tab(_tab_overview(),  label="📊 Overview",  tab_id="tab-overview"),
        dbc.Tab(_tab_segments(),  label="🗂 Segments",  tab_id="tab-segments"),
        dbc.Tab(_tab_trends(),    label="📈 24h Trends", tab_id="tab-trends"),
        dbc.Tab(_tab_pipeline(),  label="⚙️ Pipeline",  tab_id="tab-pipeline"),
    ], id="main-tabs", active_tab="tab-overview", className="mb-3 nav-tabs-custom"),

], fluid=True, className="px-4", style={"minHeight": "100vh"})


# ─────────────────────────────────────────────────────────────────────────────
# Callbacks
# ─────────────────────────────────────────────────────────────────────────────

# ── 1. Refresh gold data into store ────────────────────────────────────────
@callback(
    Output("gold-store", "data"),
    Input("interval",    "n_intervals"),
    prevent_initial_call=False,
)
def refresh_gold(_n):
    gold = _load_gold()
    # If data is stale, kick off a background pipeline refresh
    if gold and _is_data_stale(gold):
        threading.Thread(target=_run_pipeline_background, daemon=True).start()
    return json.dumps(gold, default=str) if gold else None


# ── 2. Refresh trend data into store ───────────────────────────────────────
@callback(
    Output("trend-store", "data"),
    Input("interval",     "n_intervals"),
    prevent_initial_call=False,
)
def refresh_trends(_n):
    try:
        net_df, city_df = fetch_historical_trend(hours=24)
        payload = {
            "network": net_df.to_dict("records") if not net_df.empty else [],
            "cities":  city_df.to_dict("records") if not city_df.empty else [],
        }
        return json.dumps(payload, default=str)
    except Exception:
        return None


# ── 3. Header status bar ───────────────────────────────────────────────────
@callback(
    Output("header-status", "children"),
    Input("gold-store", "data"),
)
def update_header(raw):
    gold = json.loads(raw) if raw else {}
    meta = gold.get("_meta", {})
    agg  = meta.get("aggregated_at", "")
    stale = _is_data_stale(gold) if gold else False
    try:
        dt   = datetime.fromisoformat(agg)
        time_str = dt.strftime("%H:%M:%S")
    except Exception:
        time_str = "—"

    # Storage badge
    try:
        from minio_config import STORAGE_BACKEND
        backend = STORAGE_BACKEND.upper()
        b_color = "info" if backend == "MINIO" else "secondary"
    except Exception:
        backend, b_color = "LOCAL", "secondary"

    stale_badge = dbc.Badge("⚠ STALE DATA", color="warning", className="px-2 py-1") if stale else html.Span()

    return [
        dbc.Badge(backend, color=b_color, className="px-3 py-2"),
        stale_badge,
        html.Small(f"Updated: {time_str}", className="text-muted"),
        dbc.Button("⟳ Refresh", id="btn-refresh", size="sm",
                   color="outline-info", className="border-0"),
    ]


# ── 4. Manual refresh trigger ──────────────────────────────────────────────
@callback(
    Output("interval", "n_intervals"),
    Input("btn-refresh", "n_clicks"),
    State("interval",   "n_intervals"),
    prevent_initial_call=True,
)
def manual_refresh(n, current):
    return (current or 0) + 1


# ── 5. KPI cards ───────────────────────────────────────────────────────────
@callback(
    Output("kpi-congestion-val",  "children"),
    Output("kpi-congestion-sub",  "children"),
    Output("congestion-badge",    "children"),
    Output("congestion-badge",    "color"),
    Output("kpi-speed-val",       "children"),
    Output("kpi-speed-sub",       "children"),
    Output("kpi-segs-val",        "children"),
    Output("kpi-segs-sub",        "children"),
    Output("kpi-source-val",      "children"),
    Output("kpi-source-sub",      "children"),
    Input("gold-store",           "data"),
    Input("city-search",          "value"),
)
def update_kpis(raw, city_filter):
    gold = json.loads(raw) if raw else {}
    meta = gold.get("_meta", {})
    summ = gold.get("summary", {})
    segs = gold.get("all_segments", [])

    # City filter
    if city_filter:
        segs = [s for s in segs if city_filter.lower() in str(s.get("city", "")).lower()]

    if not segs:
        return "—","—","","secondary","—","—","—","—","—","—"

    df   = pd.DataFrame(segs)
    df["speed"] = pd.to_numeric(df.get("speed", pd.Series()), errors="coerce")
    df["congestion_score"] = pd.to_numeric(df.get("congestion_score", pd.Series()), errors="coerce")

    cong  = round(float(df["congestion_score"].mean()), 1)
    speed = round(float(df["speed"].mean()), 1)
    n     = len(df)

    # Congestion label + badge colour
    if cong <= 20:   label, badge_c = "Free Flow 🟢",  "success"
    elif cong <= 45: label, badge_c = "Moderate 🟡",   "warning"
    elif cong <= 70: label, badge_c = "Heavy 🟠",      "orange"
    else:            label, badge_c = "Gridlock 🔴",   "danger"

    agg_at = meta.get("aggregated_at", "")
    try:
        dt = datetime.fromisoformat(agg_at)
        upd = dt.strftime("Updated %H:%M")
    except Exception:
        upd = "—"

    src = meta.get("data_source", "—").replace("_", " ").title()
    return (
        f"{cong}",   label,  label, badge_c,
        f"{speed}",  "km/h network average",
        f"{n:,}",    "road corridors monitored",
        src,         upd,
    )


# ── 6. Gauge chart ─────────────────────────────────────────────────────────
@callback(
    Output("chart-gauge", "figure"),
    Input("gold-store",   "data"),
    Input("city-search",  "value"),
)
def update_gauge(raw, city_filter):
    try:
        gold = json.loads(raw) if raw else {}
        segs = gold.get("all_segments", [])
        if city_filter:
            segs = [s for s in segs if city_filter.lower() in str(s.get("city", "")).lower()]

        if not segs:
            score = gold.get("summary", {}).get("network_congestion_score", 0) or 0
        else:
            df = pd.DataFrame(segs)
            df["congestion_score"] = pd.to_numeric(
                df["congestion_score"] if "congestion_score" in df.columns else pd.Series(),
                errors="coerce"
            )
            score = round(float(df["congestion_score"].mean(skipna=True)), 1)

        score = float(score) if score == score else 0.0   # NaN guard

        fig = go.Figure(go.Indicator(
            mode  = "gauge+number+delta",
            value = score,
            delta = {"reference": 50},
            number = {"suffix": "", "font": {"size": 36, "color": ACCENT}},
            gauge = {
                "axis":       {"range": [0, 100], "tickcolor": "#475569"},
                "bar":        {"color": _cong_color(score)},
                "bgcolor":    "rgba(0,0,0,0)",
                "borderwidth": 0,
                "steps": [
                    {"range": [0,  25], "color": "rgba(16,185,129,0.13)"},
                    {"range": [25, 50], "color": "rgba(245,158,11,0.13)"},
                    {"range": [50, 75], "color": "rgba(249,115,22,0.13)"},
                    {"range": [75,100], "color": "rgba(239,68,68,0.13)"},
                ],
                "threshold": {"line": {"color": "white", "width": 2},
                              "thickness": 0.75, "value": score},
            },
            title = {"text": "Congestion Score", "font": {"color": "#94a3b8", "size": 13}},
        ))
        fig.update_layout(**PLOT_LAYOUT, height=240)
        return fig
    except Exception as exc:
        return _empty_fig(f"Gauge error: {exc}")



# ── 7. Donut chart ─────────────────────────────────────────────────────────
@callback(
    Output("chart-donut", "figure"),
    Input("gold-store",   "data"),
    Input("city-search",  "value"),
)
def update_donut(raw, city_filter):
    gold = json.loads(raw) if raw else {}
    dist = gold.get("congestion_distribution", [])
    segs = gold.get("all_segments", [])

    if city_filter and segs:
        segs = [s for s in segs if city_filter.lower() in str(s.get("city","")).lower()]
        df   = pd.DataFrame(segs)
        df["congestion_level"] = df.get("congestion_level", pd.Series(dtype=str))
        dist = [{"congestion_level": lvl, "count": int(cnt)}
                for lvl, cnt in df["congestion_level"].value_counts().items()]

    if not dist:
        return _empty_fig("No data")

    labels = [d["congestion_level"] for d in dist]
    vals   = [d["count"]            for d in dist]
    colors = [CONGESTION_COLORS.get(l, "#6b7280") for l in labels]

    fig = go.Figure(go.Pie(
        labels=labels, values=vals,
        hole=0.65,
        marker=dict(colors=colors, line=dict(color="#0f1729", width=2)),
        textinfo="percent+label",
        textfont=dict(size=11, color="white"),
        hovertemplate="%{label}: %{value} segments (%{percent})<extra></extra>",
    ))
    fig.update_layout(**PLOT_LAYOUT, height=240,
                      legend=dict(orientation="v", x=1, y=0.5))
    return fig


# ── 8. Speed box chart ─────────────────────────────────────────────────────
@callback(
    Output("chart-speedbox", "figure"),
    Input("gold-store",      "data"),
    Input("city-search",     "value"),
)
def update_speedbox(raw, city_filter):
    gold = json.loads(raw) if raw else {}
    segs = gold.get("all_segments", [])
    if city_filter:
        segs = [s for s in segs if city_filter.lower() in str(s.get("city","")).lower()]
    if not segs:
        return _empty_fig("No data")

    df = pd.DataFrame(segs)
    df["speed"] = pd.to_numeric(df.get("speed", pd.Series()), errors="coerce").dropna()

    summ = gold.get("summary", {})
    fig  = go.Figure()
    fig.add_trace(go.Box(
        y=df["speed"], name="Speed (km/h)",
        marker_color=ACCENT, line_color=ACCENT,
        boxmean="sd",
        hovertemplate="Speed: %{y:.1f} km/h<extra></extra>",
    ))
    fig.update_layout(**PLOT_LAYOUT, height=240,
                      yaxis=dict(title="km/h", gridcolor="#1e293b"),
                      showlegend=False)
    return fig


# ── 9. City speed bar chart ─────────────────────────────────────────────────
@callback(
    Output("chart-city-speed", "figure"),
    Input("gold-store",        "data"),
    Input("city-search",       "value"),
)
def update_city_speed(raw, city_filter):
    gold = json.loads(raw) if raw else {}
    city_stats = gold.get("city_stats", [])
    if not city_stats:
        return _empty_fig("No data")

    df = pd.DataFrame(city_stats)
    df["avg_speed"] = pd.to_numeric(df["avg_speed"], errors="coerce")
    df = df.dropna(subset=["avg_speed"])

    if city_filter:
        df = df[df["city"].str.contains(city_filter, case=False, na=False)]

    if df.empty:
        return _empty_fig("No matching city")

    df = df.sort_values("avg_speed", ascending=True)
    colors = [_cong_color_by_speed(s) for s in df["avg_speed"]]

    fig = go.Figure(go.Bar(
        x=df["avg_speed"], y=df["city"],
        orientation="h",
        marker=dict(color=colors, line=dict(width=0)),
        customdata=df[["segments", "median_speed"]].values if "segments" in df.columns else None,
        hovertemplate=(
            "<b>%{y}</b><br>"
            "Avg Speed: %{x:.1f} km/h<br>"
            "Median: %{customdata[1]:.1f} km/h<br>"
            "Segments: %{customdata[0]}<extra></extra>"
        ) if "segments" in df.columns else "%{y}: %{x:.1f} km/h<extra></extra>",
        text=df["avg_speed"].round(1).astype(str) + " km/h",
        textposition="outside",
        textfont=dict(color="#cbd5e1", size=11),
    ))
    h = max(300, len(df) * 34)
    fig.update_layout(**PLOT_LAYOUT, height=h,
                      xaxis=dict(title="Average Speed (km/h)", gridcolor="#1e293b"),
                      yaxis=dict(gridcolor="#1e293b"),
                      bargap=0.3)
    return fig


# ── 10. Histogram ───────────────────────────────────────────────────────────
@callback(
    Output("chart-histogram", "figure"),
    Input("gold-store",       "data"),
    Input("city-search",      "value"),
)
def update_histogram(raw, city_filter):
    gold = json.loads(raw) if raw else {}
    hist = gold.get("speed_histogram", {})
    segs = gold.get("all_segments", [])

    if city_filter and segs:
        segs = [s for s in segs if city_filter.lower() in str(s.get("city","")).lower()]
        df   = pd.DataFrame(segs)
        df["speed"] = pd.to_numeric(df.get("speed", pd.Series()), errors="coerce").dropna()
        counts, edges = np.histogram(df["speed"], bins=20)
        centers = [(edges[i]+edges[i+1])/2 for i in range(len(counts))]
    else:
        centers = hist.get("bin_centers", [])
        counts  = hist.get("counts", [])

    if not centers:
        return _empty_fig("No data")

    clrs = [_cong_color_by_speed(c) for c in centers]
    fig  = go.Figure(go.Bar(
        x=centers, y=counts,
        marker=dict(color=clrs, line=dict(width=0)),
        hovertemplate="Speed: %{x:.1f} km/h<br>Count: %{y}<extra></extra>",
    ))
    fig.update_layout(**PLOT_LAYOUT, height=240,
                      xaxis=dict(title="Speed (km/h)", gridcolor="#1e293b"),
                      yaxis=dict(title="# Segments",   gridcolor="#1e293b"),
                      bargap=0.05)
    return fig


# ── 11. Segments view ───────────────────────────────────────────────────────
@callback(
    Output("chart-segments",  "figure"),
    Output("seg-table-div",   "children"),
    Input("gold-store",       "data"),
    Input("seg-toggle",       "value"),
)
def update_segments(raw, mode):
    gold = json.loads(raw) if raw else {}
    top  = gold.get("top_segments", {})
    all_s = gold.get("all_segments", [])

    if mode == "slowest":
        rows = top.get("slowest", [])
        title = "🐢 Slowest Corridors"
    elif mode == "fastest":
        rows = top.get("fastest", [])
        title = "🚀 Fastest Corridors"
    else:
        rows = all_s
        title = "🗂 All Segments"

    if not rows:
        return _empty_fig("No data"), html.P("No data", className="text-muted")

    df = pd.DataFrame(rows)
    df["speed"] = pd.to_numeric(df.get("speed", pd.Series()), errors="coerce")
    df = df.dropna(subset=["speed"]).reset_index(drop=True)

    colors = [_cong_color_by_speed(s) for s in df["speed"]]

    fig = go.Figure(go.Bar(
        x=df.get("link_name", df.index).values,
        y=df["speed"].values,
        marker=dict(color=colors, line=dict(width=0)),
        text=df["speed"].round(1).astype(str)+" km/h",
        textposition="outside",
        hovertemplate="<b>%{x}</b><br>Speed: %{y:.1f} km/h<extra></extra>",
    ))
    fig.update_layout(**PLOT_LAYOUT, height=450,
                      title=dict(text=title, font=dict(size=14,color="#94a3b8")),
                      xaxis=dict(tickangle=-35, gridcolor="#1e293b"),
                      yaxis=dict(title="Speed (km/h)", gridcolor="#1e293b"),
                      bargap=0.25)

    # Table
    show_cols = [c for c in ["link_name","city","speed","travel_time","congestion_level"]
                 if c in df.columns]
    tbl = dbc.Table.from_dataframe(
        df[show_cols].rename(columns={
            "link_name": "Corridor", "city": "City",
            "speed": "Speed (km/h)", "travel_time": "Travel Time (s)",
            "congestion_level": "Status",
        }).round({"Speed (km/h)": 1}),
        striped=True, hover=True, responsive=True,
        className="table-dark table-sm mb-0",
    )
    return fig, tbl


# ── 12. Trend charts ────────────────────────────────────────────────────────
@callback(
    Output("chart-trend-cong",  "figure"),
    Output("chart-trend-speed", "figure"),
    Output("chart-trend-city",  "figure"),
    Input("trend-store",        "data"),
    Input("trend-hours",        "value"),
)
def update_trends(raw, hours):
    empty_msg = _empty_fig("Run the pipeline a few times to build trend history")
    if not raw:
        return empty_msg, empty_msg, empty_msg
    try:
        payload   = json.loads(raw)
        net_rows  = payload.get("network", [])
        city_rows = payload.get("cities",  [])
        cutoff    = pd.Timestamp.now() - pd.Timedelta(hours=int(hours or 24))

        # ── Network congestion ─────────────────────────────────────────
        ndf = pd.DataFrame()
        if net_rows:
            ndf = pd.DataFrame(net_rows)
            ndf["timestamp"]       = pd.to_datetime(ndf["timestamp"], errors="coerce", utc=False)
            ndf["congestion_score"]= pd.to_numeric(ndf.get("congestion_score",  pd.Series()), errors="coerce")
            ndf["avg_speed_kmh"]   = pd.to_numeric(ndf.get("avg_speed_kmh",     pd.Series()), errors="coerce")
            # drop tz-awareness mismatch
            if ndf["timestamp"].dt.tz is not None:
                ndf["timestamp"] = ndf["timestamp"].dt.tz_localize(None)
            ndf = ndf[ndf["timestamp"] >= cutoff].sort_values("timestamp")

        if ndf.empty:
            fig_cong  = _empty_fig("No congestion trend yet — run the pipeline multiple times")
            fig_speed = _empty_fig("No speed trend yet")
        else:
            fig_cong = go.Figure(go.Scatter(
                x=ndf["timestamp"], y=ndf["congestion_score"],
                mode="lines+markers", fill="tozeroy",
                line=dict(color=ACCENT, width=2), fillcolor=f"{ACCENT}22",
                marker=dict(size=6), name="Congestion Score",
                hovertemplate="%{x|%H:%M}<br>Score: %{y:.1f}<extra></extra>",
            ))
            fig_cong.update_layout(**PLOT_LAYOUT, height=260,
                                   yaxis=dict(range=[0, 100], gridcolor="#1e293b"),
                                   xaxis=dict(gridcolor="#1e293b"))

            fig_speed = go.Figure(go.Scatter(
                x=ndf["timestamp"], y=ndf["avg_speed_kmh"],
                mode="lines+markers", fill="tozeroy",
                line=dict(color=ACCENT3, width=2), fillcolor=f"{ACCENT3}22",
                marker=dict(size=6), name="Avg Speed",
                hovertemplate="%{x|%H:%M}<br>Speed: %{y:.1f} km/h<extra></extra>",
            ))
            fig_speed.update_layout(**PLOT_LAYOUT, height=260,
                                    yaxis=dict(title="km/h", gridcolor="#1e293b"),
                                    xaxis=dict(gridcolor="#1e293b"))

        # ── City speed trends ─────────────────────────────────────────
        fig_city = _empty_fig("No city trend data yet")
        if city_rows:
            cdf = pd.DataFrame(city_rows)
            cdf["timestamp"]    = pd.to_datetime(cdf["timestamp"], errors="coerce", utc=False)
            cdf["avg_speed_kmh"]= pd.to_numeric(cdf.get("avg_speed_kmh", pd.Series()), errors="coerce")
            if cdf["timestamp"].dt.tz is not None:
                cdf["timestamp"] = cdf["timestamp"].dt.tz_localize(None)
            cdf = cdf[cdf["timestamp"] >= cutoff].sort_values("timestamp")
            if not cdf.empty and "city" in cdf.columns:
                top_cities = (cdf.groupby("city")["avg_speed_kmh"].mean()
                              .nlargest(8).index.tolist())
                cdf = cdf[cdf["city"].isin(top_cities)]
                fig_city = go.Figure()
                for city in top_cities:
                    cd = cdf[cdf["city"] == city]
                    fig_city.add_trace(go.Scatter(
                        x=cd["timestamp"], y=cd["avg_speed_kmh"],
                        mode="lines+markers", name=city,
                        line=dict(width=2), marker=dict(size=4),
                        hovertemplate=f"<b>{city}</b><br>%{{x|%H:%M}} — %{{y:.1f}} km/h<extra></extra>",
                    ))
                fig_city.update_layout(
                    **PLOT_LAYOUT, height=300,
                    yaxis=dict(title="km/h", gridcolor="#1e293b"),
                    xaxis=dict(gridcolor="#1e293b"),
                    legend=dict(orientation="h", y=-0.3),
                )

        return fig_cong, fig_speed, fig_city

    except Exception as exc:
        err = _empty_fig(f"Trend error: {exc}")
        return err, err, err


# ── 13. Pipeline trigger ────────────────────────────────────────────────────
@callback(
    Output("pipe-status",    "children"),
    Output("pipe-status",    "color"),
    Output("btn-run-pipeline","disabled"),
    Input("btn-run-pipeline","n_clicks"),
    prevent_initial_call=True,
)
def run_pipeline(n):
    if not n:
        raise PreventUpdate
    try:
        from etl.agent import run_full_pipeline
        result = run_full_pipeline()
        dur    = result.get("total_duration_s", 0)
        return f"✅ Pipeline completed in {dur:.1f}s — data refreshed!", "success", False
    except Exception as exc:
        return f"❌ Pipeline failed: {exc}", "danger", False


# ── 14. Storage health ──────────────────────────────────────────────────────
@callback(
    Output("storage-health-div", "children"),
    Input("interval",            "n_intervals"),
)
def update_storage_health(_n):
    try:
        from minio_config import (STORAGE_BACKEND, MINIO_ENDPOINT,
                                  is_minio_enabled, get_minio_client, ALL_BUCKETS)
        rows = [
            ("Backend",  STORAGE_BACKEND.upper()),
            ("Endpoint", MINIO_ENDPOINT if is_minio_enabled() else "N/A"),
        ]
        minio_ok = False
        if is_minio_enabled():
            try:
                client  = get_minio_client()
                buckets = [b.name for b in client.list_buckets()]
                minio_ok = all(b in buckets for b in ALL_BUCKETS)
                rows.append(("MinIO", "🟢 Connected" if minio_ok else "🟡 Partial"))
            except Exception:
                rows.append(("MinIO", "🔴 Unavailable"))
        else:
            rows.append(("MinIO", "— (local mode)"))
    except Exception:
        rows = [("Backend", "unknown"), ("Endpoint", "—"), ("MinIO", "—")]

    return dbc.Table([
        html.Tbody([html.Tr([html.Th(k), html.Td(v)]) for k, v in rows])
    ], borderless=True, size="sm",
       style={"color": "#cbd5e1", "background": "transparent"})


# ── 15. Search clear button ─────────────────────────────────────────────────
@callback(
    Output("city-search", "value"),
    Input("search-clear", "n_clicks"),
    prevent_initial_call=True,
)
def clear_search(_n):
    return ""


# ─────────────────────────────────────────────────────────────────────────────
# Utility functions
# ─────────────────────────────────────────────────────────────────────────────
def _cong_color(score: float) -> str:
    if score <= 20:   return "#10b981"
    if score <= 45:   return "#f59e0b"
    if score <= 70:   return "#f97316"
    return "#ef4444"


def _cong_color_by_speed(speed: float) -> str:
    if speed >= 60:   return "#10b981"
    if speed >= 35:   return "#f59e0b"
    if speed >= 15:   return "#f97316"
    return "#ef4444"


def _empty_fig(msg: str = "No data") -> go.Figure:
    fig = go.Figure()
    fig.update_layout(
        **PLOT_LAYOUT,
        annotations=[dict(text=msg, x=0.5, y=0.5, xref="paper", yref="paper",
                          showarrow=False, font=dict(size=14, color="#475569"))],
    )
    return fig


# ─────────────────────────────────────────────────────────────────────────────
# Custom CSS injected via index_string
# ─────────────────────────────────────────────────────────────────────────────
app.index_string = """
<!DOCTYPE html>
<html>
<head>
  {%metas%}
  <title>{%title%}</title>
  {%favicon%}
  {%css%}
  <style>
    :root {
      --accent: #00d4ff;
      --accent2: #a855f7;
      --accent3: #10b981;
    }
    body { background: #090e1a !important; font-family: 'Inter', sans-serif !important; }

    /* ── Nav Tabs ── */
    .nav-tabs-custom .nav-link { color: #64748b !important; border: none !important;
      padding: .6rem 1.2rem; font-weight: 500; transition: all .2s; }
    .nav-tabs-custom .nav-link:hover { color: var(--accent) !important; }
    .nav-tabs-custom .nav-link.active { color: var(--accent) !important;
      border-bottom: 2px solid var(--accent) !important;
      background: rgba(0,212,255,.07) !important; border-radius: 6px 6px 0 0; }

    /* ── Cards ── */
    .chart-card { background: rgba(255,255,255,.04) !important;
      border: 1px solid rgba(255,255,255,.08) !important;
      border-radius: 16px !important; transition: border-color .3s; }
    .chart-card:hover { border-color: rgba(0,212,255,.3) !important; }
    .card-header { background: transparent !important; border-bottom: 1px solid rgba(255,255,255,.06) !important;
      color: #94a3b8 !important; font-size: .85rem; font-weight: 600; letter-spacing: .05em; text-transform: uppercase; }

    /* ── KPI card ── */
    .kpi-card { border-radius: 16px !important; transition: all .3s; cursor: default; }
    .kpi-card:hover { transform: translateY(-3px); box-shadow: 0 8px 32px rgba(0,212,255,.12) !important; }
    .kpi-title { font-size: .8rem; font-weight: 600; color: #64748b; text-transform: uppercase; letter-spacing: .05em; }
    .kpi-icon  { font-size: 1.4rem; }

    /* ── Pipeline flow ── */
    .pipeline-flow-row { display: flex; align-items: center; gap: 8px;
      overflow-x: auto; padding: 1.5rem 0; }
    .flow-node { display: flex; flex-direction: column; align-items: center; gap: 4px;
      padding: 12px 16px; border-radius: 12px; background: rgba(255,255,255,.04);
      border: 1px solid rgba(255,255,255,.08); min-width: 90px; text-align: center;
      transition: all .25s; }
    .flow-node:hover { background: rgba(0,212,255,.08);
      border-color: var(--accent); transform: translateY(-2px); }
    .flow-emoji { font-size: 1.6rem; }
    .flow-label { font-size: .8rem; font-weight: 700; }
    .flow-sub   { font-size: .68rem; }
    .flow-arrow { font-size: 1.4rem; color: #334155; flex-shrink: 0; }

    /* ── Segment radio ── */
    .seg-radio .form-check-label { color: #94a3b8; font-weight: 500; }
    .seg-radio .form-check-input:checked { background-color: var(--accent); border-color: var(--accent); }

    /* ── Table dark ── */
    .table-dark { --bs-table-bg: transparent; font-size: .82rem; }
    .table-dark th { color: #64748b; text-transform: uppercase; font-size: .7rem; letter-spacing: .05em; }

    /* ── Scrollbar ── */
    ::-webkit-scrollbar { width: 6px; height: 6px; }
    ::-webkit-scrollbar-track { background: #0f172a; }
    ::-webkit-scrollbar-thumb { background: #334155; border-radius: 3px; }
    ::-webkit-scrollbar-thumb:hover { background: #475569; }

    /* ── Input group ── */
    .form-control, .input-group-text { background: rgba(255,255,255,.05) !important;
      border-color: rgba(255,255,255,.1) !important; color: #e2e8f0 !important; }
    .form-control::placeholder { color: #475569 !important; }
    .form-control:focus { border-color: var(--accent) !important;
      box-shadow: 0 0 0 2px rgba(0,212,255,.15) !important; }

    /* Header border */
    .border-bottom { border-color: rgba(0,212,255,.15) !important; }

    /* Plotly chart bg fix */
    .js-plotly-plot .plotly { border-radius: 8px; }
    .modebar { background: transparent !important; }
    .modebar-btn path { fill: #334155 !important; }
  </style>
</head>
<body>
  {%app_entry%}
  <footer>
    {%config%}
    {%scripts%}
    {%renderer%}
  </footer>
</body>
</html>
"""


# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    app.run(debug=True, port=8050)
