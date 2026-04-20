# 📊 Interactive Dashboard - TrafficIQ

## Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [app.py Structure](#apppy-structure)
- [Dash Callback System](#dash-callback-system)
- [4 Dashboard Tabs](#4-dashboard-tabs)
- [KPI Cards](#kpi-cards)
- [Charts Explained](#charts-explained)
- [Auto-Refresh and Stores](#auto-refresh-and-stores)
- [Pipeline Trigger Button](#pipeline-trigger-button)
- [Stale Data Detection](#stale-data-detection)

---

## Overview

**Location**: `/app.py`

The TrafficIQ dashboard is a **Plotly Dash** application that:
- Reads the Gold `latest.json` every 60 seconds
- Displays real-time traffic KPIs, charts, and maps
- Allows city-level filtering with a search box
- Provides a pipeline "Run" button (triggers ETL in background)
- Detects stale data and initiates auto-refresh

**Access**: http://localhost:8050

**Theme**: CYBORG (dark) via `dash-bootstrap-components`

---

## Architecture

### How Dash Works

```
Browser
   ↓ User interacts (clicks, types)
   ↓ Dash callback fires
Server (Python)
   ↓ Callback reads data from dcc.Store
   ↓ Returns updated figures/text
Browser
   ↓ Page updates without full reload
```

**Key Dash concepts**:
- `dcc.Store`: Client-side JSON store (holds Gold data)
- `dcc.Interval`: Timer that fires every N milliseconds
- `@callback`: Maps Input → Output (reactive programming)

---

## app.py Structure

```
app.py
├── Imports (dash, plotly, pandas, etc.)
├── Constants (colors, REFRESH_MS, PLOT_LAYOUT)
├── app = dash.Dash(...)  ← App initialization
├── Helper functions
│   ├── _load_gold()      ← Loads Gold JSON (with fallbacks)
│   ├── _is_data_stale()  ← Checks data age
│   └── _run_pipeline_background()  ← Background thread runner
├── Reusable UI components
│   ├── _kpi_card()       ← KPI metric cards
│   ├── _section_title()  ← Section headers
│   ├── _flow_node()      ← Pipeline flow diagram nodes
│   └── _flow_arrow()     ← Pipeline flow arrows
├── Tab layout functions
│   ├── _tab_overview()   ← Overview tab
│   ├── _tab_segments()   ← Segments tab
│   ├── _tab_trends()     ← 24h Trends tab
│   └── _tab_pipeline()   ← Pipeline status tab
├── app.layout            ← Full page layout
└── Callbacks (12 total)
```

---

## Dash Callback System

### How Callbacks Work

```python
@callback(
    Output("kpi-speed-val", "children"),   # ← What to update
    Input("gold-store",     "data"),       # ← What triggers update
    Input("city-search",    "value"),      # ← Additional trigger
)
def update_speed_kpi(raw_data, city_filter):
    gold = json.loads(raw_data)
    # ... compute value
    return f"{avg_speed:.1f}"    # ← Goes to Output target
```

**Flow**:
1. `gold-store` data changes (interval fires → new data loaded)
2. All callbacks that have `gold-store` as Input fire simultaneously
3. Each callback returns its output value
4. Dash updates the relevant DOM elements in the browser

---

### Data Store Pattern

```python
# Store 1: Current Gold data (refreshed every 60s)
dcc.Store(id="gold-store")

# Store 2: Historical trend data (refreshed every 60s)
dcc.Store(id="trend-store")

# Timer that triggers both stores
dcc.Interval(id="interval", interval=60_000, n_intervals=0)
```

**Why use Stores?**
- Load data **once** per interval
- **Share** the data across all 12 callbacks without redundant file reads
- Fast: JSON stored in browser memory (no server round-trip per chart)

---

## 4 Dashboard Tabs

### Tab 1: 📊 Overview

```
┌────────────────────────────────────────────────────────────────┐
│ 🔍 Filter by city…  [✕]                                        │
├───────────────┬───────────────┬───────────────┬───────────────┤
│ Congestion    │ Avg Speed     │ Segments      │ Data Source   │
│ Score: 42.7   │ 38.4 km/h     │ 4,987         │ TomTom        │
│ Moderate 🟡   │ network avg   │ road corridors│ Updated 14:30 │
├───────────────┴───────────────┴───────────────┴───────────────┤
│ Gauge Chart     │ Donut Chart         │ Speed Box Chart        │
│ (0–100 score)   │ (level distribution)│ (quartiles)            │
├─────────────────────────────────────────────────────────────────│
│ Average Speed by City (horizontal bar)                          │
├─────────────────────────────────────────────────────────────────│
│ Speed Distribution Histogram                                     │
└─────────────────────────────────────────────────────────────────┘
```

---

### Tab 2: 🗂 Segments

```
┌────────────────────────────────────────────────────────────────┐
│ [🐢 Slowest] [🚀 Fastest] [🗂 All]                             │
├────────────────────────────────────────────────────────────────┤
│ Segments bar chart (vertical, colour-coded by speed)           │
├────────────────────────────────────────────────────────────────┤
│ Segment Details table                                           │
│ (link_name, speed, travel_time, city, congestion_level)         │
└────────────────────────────────────────────────────────────────┘
```

---

### Tab 3: 📈 24h Trends

```
┌────────────────────────────────────────────────────────────────┐
│ [6h] [12h] [24h]                                                │
├────────────────────────────────────────────────────────────────┤
│ Network Congestion Score Over Time (area chart)                 │
├────────────────────────────────────────────────────────────────┤
│ Network Average Speed Over Time (line chart)                    │
├────────────────────────────────────────────────────────────────┤
│ Per-City Speed Trends — Top 8 cities (multi-line chart)         │
└────────────────────────────────────────────────────────────────┘
```

---

### Tab 4: ⚙️ Pipeline

```
┌────────────────────────────────────┬───────────────────────────┐
│ Medallion ETL Architecture         │ Storage Health             │
│                                    │                            │
│ 🌐 API → 🥉 Bronze → 🥈 Silver    │ 🥉 traffic-bronze         │
│        → 🥇 Gold  → 🗄️ MinIO     │    Raw JSON extracts       │
│                                    │ 🥈 traffic-silver         │
│ [▶ Run Pipeline]  Ready ✓          │    Cleaned CSV files       │
│                                    │ 🥇 traffic-gold           │
│                                    │    KPI JSON + archive      │
│                                    │                            │
│                                    │ [Open MinIO Console ↗]    │
└────────────────────────────────────┴───────────────────────────┘
```

---

## KPI Cards

```python
def _kpi_card(title, value_id, sub_id, icon, color=ACCENT, badge_id=None):
    return dbc.Card(
        dbc.CardBody([
            html.Div([
                html.Span(icon, className="kpi-icon me-2"),
                html.Span(title, className="kpi-title"),
                badge,
            ]),
            html.H2(id=value_id, children="—", style={"color": color}),
            html.P(id=sub_id, children="—", className="text-muted"),
        ]),
        className="kpi-card h-100",
    )
```

**What it does**:
- Generic card component with 4 customisable IDs (value, sub-text, badge)
- Callback updates `value_id` and `sub_id` independently

**4 KPI Cards**:
| Card | value_id | sub_id | Example |
|------|----------|--------|---------|
| Congestion Score | `kpi-congestion-val` | `kpi-congestion-sub` | `42.7` / `Moderate 🟡` |
| Avg Speed | `kpi-speed-val` | `kpi-speed-sub` | `38.4` / `km/h network average` |
| Segments | `kpi-segs-val` | `kpi-segs-sub` | `4,987` / `road corridors monitored` |
| Data Source | `kpi-source-val` | `kpi-source-sub` | `TomTom` / `Updated 14:30` |

---

## Charts Explained

### 1. Network Congestion Gauge

```python
fig = go.Figure(go.Indicator(
    mode  = "gauge+number+delta",
    value = score,
    delta = {"reference": 50},  # Shows change from "neutral" 50
    gauge = {
        "axis":  {"range": [0, 100]},
        "bar":   {"color": _cong_color(score)},
        "steps": [
            {"range": [0,  25], "color": "rgba(16,185,129,0.13)"},  # green
            {"range": [25, 50], "color": "rgba(245,158,11,0.13)"},  # yellow
            {"range": [50, 75], "color": "rgba(249,115,22,0.13)"},  # orange
            {"range": [75,100], "color": "rgba(239,68,68,0.13)"},   # red
        ],
    },
))
```

**Reads**: `gold["summary"]["network_congestion_score"]`
**Shows**: Current network congestion (0 = free flow, 100 = gridlock)

---

### 2. Congestion Distribution Donut

```python
fig = go.Figure(go.Pie(
    labels=labels, values=vals,
    hole=0.65,  # Makes it a donut (65% hollow)
    marker=dict(colors=[CONGESTION_COLORS[l] for l in labels]),
))
```

**Reads**: `gold["congestion_distribution"]`
**Shows**: What proportion of segments are Free Flow / Moderate / Heavy / Gridlock

---

### 3. City Speed Bar Chart

```python
fig = go.Figure(go.Bar(
    x=df["avg_speed"], y=df["city"],
    orientation="h",  # Horizontal bar
    marker=dict(color=[_cong_color_by_speed(s) for s in df["avg_speed"]]),
    text=df["avg_speed"].round(1).astype(str) + " km/h",
    textposition="outside",
))
```

**Reads**: `gold["city_stats"]`
**Shows**: Average speed per city, colour-coded (red=slow, green=fast)

---

### 4. Speed Histogram

```python
fig = go.Figure(go.Bar(
    x=bin_centers, y=counts,
    marker=dict(color=[_cong_color_by_speed(c) for c in bin_centers]),
))
```

**Reads**: `gold["speed_histogram"]`
**Shows**: Distribution of segment speeds across 20 equal-width bins

---

### 5. Segments Bar Chart

```python
fig = go.Figure(go.Bar(
    x=df["link_name"],
    y=df["speed"],
    text=df["speed"].round(1) + " km/h",
    textposition="outside",
))
```

**Reads**: `gold["top_segments"]["slowest"]` or `fastest` or `gold["all_segments"]`
**Shows**: Speed per road segment, sorted by the chosen mode

---

## Auto-Refresh and Stores

### Refresh Flow

```
dcc.Interval fires every 60s
         ↓
refresh_gold() callback fires
         ↓
_load_gold() reads latest.json (local or MinIO)
         ↓
gold-store.data = JSON string of Gold payload
         ↓
All 12 chart/KPI callbacks fire simultaneously
         ↓
All charts and KPIs update in browser
```

---

### _load_gold() with Fallback Chain

```python
def _load_gold() -> dict:
    # 1. Try fresh data (not stale)
    gold = fetch_from_gold(ignore_stale=False)
    if gold is not None:
        return gold

    # 2. Fallback: accept stale data
    gold = fetch_from_gold(ignore_stale=True)
    if gold is not None:
        return gold

    # 3. Last resort: direct file read
    _f = Path("buckets/gold/latest.json")
    if _f.exists():
        return json.load(open(_f))

    return {}
```

**Why three layers of fallback?**
- Layer 1: Normal operation (data ≤ 2h old)
- Layer 2: After a long gap (show something rather than blank)
- Layer 3: Bypasses `src/data_fetcher.py` completely (emergency fallback)

---

## Pipeline Trigger Button

```python
@callback(
    Output("pipe-status", "children"),
    Input("btn-run-pipeline", "n_clicks"),
    prevent_initial_call=True,
)
def run_pipeline(n_clicks):
    if n_clicks:
        threading.Thread(
            target=_run_pipeline_background,
            daemon=True
        ).start()
        return "⚙️ Pipeline running in background…"
```

**What it does**:
- Starts ETL pipeline in a background **daemon thread**
- Returns status message immediately (non-blocking UI)
- `daemon=True`: Thread dies when main process exits (no zombie threads)

**Thread safety**:
```python
_pipeline_running = False
_pipeline_lock    = threading.Lock()

def _run_pipeline_background():
    with _pipeline_lock:
        if _pipeline_running:
            return  # Prevent double-run
        _pipeline_running = True
    try:
        run_full_pipeline()
    finally:
        _pipeline_running = False
```

---

## Stale Data Detection

```python
def _is_data_stale(gold: dict) -> bool:
    """Return True if the gold data is older than 2 hours."""
    agg_at = gold.get("_meta", {}).get("aggregated_at", "")
    dt     = datetime.fromisoformat(agg_at)
    age    = (datetime.now() - dt).total_seconds()
    return age > 7200  # 2 hours
```

**Stale data response**:
```python
if gold and _is_data_stale(gold):
    # Kick off background pipeline refresh
    threading.Thread(target=_run_pipeline_background, daemon=True).start()
    # Show warning badge
    stale_badge = dbc.Badge("⚠ STALE DATA", color="warning")
```

---

## Color System

```python
ACCENT       = "#00d4ff"   # Cyan — primary brand color
ACCENT2      = "#a855f7"   # Purple
ACCENT3      = "#10b981"   # Emerald green
BRONZE_CLR   = "#cd7f32"   # Bronze
SILVER_CLR   = "#c0c0c0"   # Silver
GOLD_CLR     = "#ffd700"   # Gold

CONGESTION_COLORS = {
    "Free Flow": "#10b981",   # Green
    "Moderate":  "#f59e0b",   # Amber
    "Heavy":     "#f97316",   # Orange
    "Gridlock":  "#ef4444",   # Red
    "Unknown":   "#6b7280",   # Gray
}
```

**Speed-based coloring** (used in charts):
```python
def _cong_color_by_speed(speed: float) -> str:
    if speed >= 60: return "#10b981"   # Free Flow — green
    if speed >= 35: return "#f59e0b"   # Moderate — amber
    if speed >= 15: return "#f97316"   # Heavy — orange
    return "#ef4444"                   # Gridlock — red
```

---

## Summary

### Dashboard Features

- ✅ Auto-refresh every 60 seconds
- ✅ City filter search (wired to all Overview charts)
- ✅ 4 tabs with 10+ charts
- ✅ Pipeline trigger button (background thread)
- ✅ Stale data warning badge
- ✅ Responsive layout (Bootstrap grid)
- ✅ Dark CYBORG theme
- ✅ MinIO console quick-link

### Callback Count

| Callback | Triggered By | Updates |
|----------|-------------|---------|
| refresh_gold | Interval | gold-store |
| refresh_trends | Interval | trend-store |
| update_header | gold-store | Header bar |
| update_kpis | gold-store, city-search | 4 KPI cards |
| update_gauge | gold-store, city-search | Gauge chart |
| update_donut | gold-store, city-search | Donut chart |
| update_speedbox | gold-store, city-search | Box chart |
| update_city_speed | gold-store, city-search | City bar |
| update_histogram | gold-store, city-search | Histogram |
| update_segments | gold-store, seg-toggle | Segments bar + table |
| update_trend_charts | trend-store, trend-hours | 3 trend charts |
| run_pipeline | btn-run-pipeline | Status alert |

---

## Next Steps

You've seen all the components! Let's put it all together → **[10-COMPLETE-WORKFLOW.md](10-COMPLETE-WORKFLOW.md)**
