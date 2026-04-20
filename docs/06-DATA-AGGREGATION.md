# 🥇 Data Aggregation - Gold Layer

## Table of Contents
- [Overview](#overview)
- [aggregate_silver_to_gold() - Main Function](#aggregate_silver_to_gold---main-function)
- [Network Summary KPIs](#network-summary-kpis)
- [Congestion Distribution](#congestion-distribution)
- [City Statistics](#city-statistics)
- [Per-City Congestion Breakdown](#per-city-congestion-breakdown)
- [Speed Histogram](#speed-histogram)
- [Top Segments](#top-segments)
- [All Segments](#all-segments)
- [Gold JSON Structure](#gold-json-structure)
- [Archive Strategy](#archive-strategy)
- [Performance Optimisations](#performance-optimisations)

---

## Overview

**Location**: `/etl/aggregate.py`

This module reads a Silver CSV and computes all KPIs needed by the dashboard, writing a structured JSON to the Gold bucket.

**Input**:
```
buckets/silver/traffic_YYYYMMDD_HHMMSS.csv
```

**Output**:
```
buckets/gold/latest.json          ← always overwritten (dashboard reads this)
buckets/gold/archive/traffic_YYYYMMDD_HHMMSS.json  ← historical copy
MinIO: traffic-gold/latest.json
MinIO: traffic-gold/archive/traffic_YYYYMMDD_HHMMSS.json
```

---

## aggregate_silver_to_gold() - Main Function

```python
def aggregate_silver_to_gold(silver_path: str) -> str:
    df = _load_silver(silver_path)

    # Ensure numeric types
    df["speed"]            = pd.to_numeric(df["speed"],            errors="coerce")
    df["travel_time"]      = pd.to_numeric(df.get("travel_time"), errors="coerce")
    df["congestion_score"] = pd.to_numeric(df.get("congestion_score"), errors="coerce")
    df = df.dropna(subset=["speed"])

    # Pre-compute value_counts once
    level_counts  = df["congestion_level"].value_counts().to_dict()
    aggregated_at = datetime.now().isoformat()
```

**What it does**:
- Re-validates numeric types (in case of CSV read artifacts)
- Drops any remaining null speed rows
- **Computes `level_counts` once**, then shares it across multiple functions

**Why pre-compute `level_counts`?**
```python
# Bad: calls value_counts() multiple times
summary = _compute_summary(df)           # value_counts() #1
dist    = _compute_congestion_dist(df)   # value_counts() #2

# Good: compute once, pass to both
level_counts = df["congestion_level"].value_counts().to_dict()
summary = _compute_summary(df, level_counts)           # no extra computation
dist    = _compute_congestion_dist(level_counts)       # no extra computation
```

---

## Network Summary KPIs

```python
def _compute_summary(df: pd.DataFrame, level_counts: dict) -> dict:
    total = len(df)
    return {
        "total_segments":           total,
        "avg_speed_kmh":            round(float(df["speed"].mean()),   2),
        "median_speed_kmh":         round(float(df["speed"].median()), 2),
        "min_speed_kmh":            round(float(df["speed"].min()),    2),
        "max_speed_kmh":            round(float(df["speed"].max()),    2),
        "network_congestion_score": round(float(df["congestion_score"].mean()), 1),
        "pct_free_flow": round(level_counts.get("Free Flow", 0) / total * 100, 1),
        "pct_moderate":  round(level_counts.get("Moderate",  0) / total * 100, 1),
        "pct_heavy":     round(level_counts.get("Heavy",     0) / total * 100, 1),
        "pct_gridlock":  round(level_counts.get("Gridlock",  0) / total * 100, 1),
    }
```

**What it does**:
- Computes network-level (all segments) KPIs
- `float()` wrapper: Converts numpy scalars to Python native types (JSON-serializable)
- `round(..., 2)`: Limits precision for dashboard display

**Example output**:
```json
{
  "total_segments": 4987,
  "avg_speed_kmh": 38.42,
  "median_speed_kmh": 36.5,
  "min_speed_kmh": 8.1,
  "max_speed_kmh": 88.3,
  "network_congestion_score": 42.7,
  "pct_free_flow": 31.2,
  "pct_moderate": 44.8,
  "pct_heavy": 18.3,
  "pct_gridlock": 5.7
}
```

**Dashboard use**:
- `network_congestion_score` → Gauge chart (0–100)
- `avg_speed_kmh` → "Avg Speed" KPI card
- `pct_*` → Percentage breakdown in tooltip

---

## Congestion Distribution

```python
def _compute_congestion_dist(level_counts: dict) -> list[dict]:
    order = ["Gridlock", "Heavy", "Moderate", "Free Flow", "Unknown"]
    return [
        {"congestion_level": lvl, "count": int(level_counts.get(lvl, 0))}
        for lvl in order
    ]
```

**What it does**:
- Converts `level_counts` dict into an ordered list of records
- Fixed ordering: worst (Gridlock) first — matches intuitive chart order
- `int()` wrapper: Converts numpy int64 to Python int (JSON-safe)

**Example output**:
```json
[
  {"congestion_level": "Gridlock",  "count": 284},
  {"congestion_level": "Heavy",     "count": 912},
  {"congestion_level": "Moderate",  "count": 2235},
  {"congestion_level": "Free Flow", "count": 1556},
  {"congestion_level": "Unknown",   "count": 0}
]
```

**Dashboard use**:
- Donut chart on Overview tab showing proportion of each congestion level

---

## City Statistics

```python
def _compute_city_stats(df: pd.DataFrame) -> list[dict]:
    grp = (
        df.groupby("city")["speed"]
        .agg(avg_speed="mean", median_speed="median", segments="count")
        .reset_index()
        .sort_values("avg_speed")
    )
    grp["avg_speed"]    = grp["avg_speed"].round(2)
    grp["median_speed"] = grp["median_speed"].round(2)
    return _df_to_records(grp)
```

**What it does**:
- Groups by city, computes 3 metrics per city
- `agg()` with dict of `{"metric_name": "aggfunc"}` — clean chained aggregation
- `sort_values("avg_speed")`: Slowest cities first (congestion-first view)

**Example output**:
```json
[
  {"city": "Bengaluru", "avg_speed": 26.3, "median_speed": 25.0, "segments": 487},
  {"city": "Hubballi",  "avg_speed": 35.8, "median_speed": 33.5, "segments": 124},
  {"city": "Mysuru",    "avg_speed": 44.2, "median_speed": 43.0, "segments": 98},
  {"city": "Mangaluru", "avg_speed": 51.7, "median_speed": 50.5, "segments": 76}
]
```

**Dashboard use**:
- Horizontal bar chart "Average Speed by City" on Overview tab
- Colour-coded by congestion level (red = slow, green = fast)

---

## Per-City Congestion Breakdown

```python
def _compute_congestion_by_city(df: pd.DataFrame) -> list[dict]:
    grp    = df.groupby(["city", "congestion_level"]).size().reset_index(name="count")
    totals = grp.groupby("city")["count"].transform("sum")
    grp["pct"] = (grp["count"] / totals * 100).round(1)
    return _df_to_records(grp)
```

**What it does**:
- Multi-level group by: each city × congestion level combination
- `transform("sum")`: Broadcasts city totals back to each row for percentage calculation
- Provides both absolute count and percentage

**Example output**:
```json
[
  {"city": "Bengaluru", "congestion_level": "Heavy",    "count": 145, "pct": 29.8},
  {"city": "Bengaluru", "congestion_level": "Moderate", "count": 201, "pct": 41.3},
  {"city": "Bengaluru", "congestion_level": "Free Flow","count": 141, "pct": 29.0},
  {"city": "Mysuru",    "congestion_level": "Free Flow","count": 67,  "pct": 68.4},
  ...
]
```

---

## Speed Histogram

```python
def _speed_histogram(df: pd.DataFrame, bins: int = 20) -> dict:
    counts, edges = np.histogram(df["speed"].dropna(), bins=bins)
    return {
        "bin_centers": [round((edges[i] + edges[i+1]) / 2, 1) for i in range(len(counts))],
        "counts":      counts.tolist(),
    }
```

**What it does**:
- `np.histogram()`: Bins speeds into 20 equal-width buckets
- Returns bin centers (midpoint of each bucket) for plotting
- `counts.tolist()`: Converts numpy array to Python list (JSON-safe)

**Example output**:
```json
{
  "bin_centers": [5.4, 9.8, 14.2, 18.6, 23.0, 27.4, ...],
  "counts":      [12, 45, 134, 289, 421, 387, ...]
}
```

**Dashboard use**:
- Bar chart "Speed Distribution Histogram" on Overview tab
- Colour-coded by congestion level (red = slow, green = fast)

---

## Top Segments

```python
def _top_segments(df: pd.DataFrame, n: int = 10) -> dict:
    cols    = [c for c in ["link_id", "link_name", "speed", "travel_time",
                            "congestion_level", "city"] if c in df.columns]
    slowest = _df_to_records(df.nsmallest(n, "speed")[cols].reset_index(drop=True))
    fastest = _df_to_records(df.nlargest(n,  "speed")[cols].reset_index(drop=True))
    return {"slowest": slowest, "fastest": fastest}
```

**What it does**:
- `nsmallest(10, "speed")`: Pandas optimised method to find 10 rows with lowest speed
- `nlargest(10, "speed")`: 10 rows with highest speed
- `[cols]`: Selects only relevant columns for dashboard consumption

**Why `nsmallest` instead of `sort_values() + head()`?**
- `nsmallest` is O(n log k) where k=10, not O(n log n)
- Faster for large DataFrames (5000 rows)

**Example slowest output**:
```json
[
  {"link_id": "11", "link_name": "Cowl Bazaar, Ballari", "speed": 8.3, "congestion_level": "Gridlock", "city": "Ballari"},
  {"link_id": "1",  "link_name": "MG Road, Bengaluru",   "speed": 12.7, "congestion_level": "Gridlock", "city": "Bengaluru"},
  ...
]
```

**Dashboard use**:
- Segments tab: "Slowest Corridors" and "Fastest Corridors" bar charts

---

## All Segments

```python
"all_segments": _df_to_records(
    df.drop(columns=["processed_at", "data_source"], errors="ignore")
      .reset_index(drop=True)
),
```

**What it does**:
- Includes ALL segments (for "All" view in Segments tab)
- Drops internal audit columns not needed by dashboard
- `reset_index(drop=True)`: Removes DataFrame row indices

---

## JSON Serialisation Helper

```python
def _safe_val(v):
    """Convert numpy scalars to Python native types for JSON serialisation."""
    if isinstance(v, (np.integer,)):  return int(v)
    if isinstance(v, (np.floating,)): return None if np.isnan(v) else float(v)
    if isinstance(v, float) and np.isnan(v): return None
    return v

def _df_to_records(df: pd.DataFrame) -> list[dict]:
    """Convert DataFrame to JSON-safe list of dicts (vectorised)."""
    clean   = df.where(df.notna(), other=None)   # NaN → None (JSON null)
    records = clean.to_dict(orient="records")
    return [{k: _safe_val(v) for k, v in row.items()} for row in records]
```

**What it does**:
- `df.where(df.notna(), other=None)`: Vectorized NaN → None replacement
- `json.dumps()` cannot handle numpy scalars or NaN — this ensures compatibility
- **Performance**: `to_dict(orient="records")` is much faster than per-row iteration

---

## Gold JSON Structure

Complete structure of `latest.json`:

```json
{
  "_meta": {
    "aggregated_at": "2026-04-16T14:30:12.456789",
    "silver_source": "traffic_20260416_143000.csv",
    "record_count":  4987,
    "data_source":   "tomtom"
  },
  "summary": { ... },                    // Network KPIs
  "congestion_distribution": [ ... ],    // Count per level
  "city_stats": [ ... ],                 // Per-city averages
  "congestion_by_city": [ ... ],         // Per-city level breakdown
  "speed_histogram": { ... },            // Histogram bins
  "top_segments": {
    "slowest": [ ... ],                  // 10 slowest corridors
    "fastest": [ ... ]                   // 10 fastest corridors
  },
  "all_segments": [ ... ]                // All 4987 segments
}
```

---

## Archive Strategy

```python
timestamp    = datetime.now().strftime("%Y%m%d_%H%M%S")
archive_name = f"traffic_{timestamp}.json"
archive_path = ARCHIVE_DIR / archive_name

with open(LATEST_FILE, "w", encoding="utf-8") as f:
    json.dump(gold_payload, f, indent=2, default=str)

shutil.copy2(LATEST_FILE, archive_path)
```

**What it does**:
- Writes `latest.json` first (atomic write)
- `shutil.copy2()`: Copies to archive directory with metadata preservation
- Naming: `traffic_20260416_143000.json` — timestamped archive

**Archive enables**:
- Historical trend data (24h chart in dashboard)
- Backfilling or replaying old data
- Debugging "what was the network like at 14:30?"

---

## Performance Optimisations

### Pre-computed value_counts

```python
level_counts = df["congestion_level"].value_counts().to_dict()
# Shared between _compute_summary() and _compute_congestion_dist()
```
- Avoids calling `value_counts()` twice
- O(n) → computed once

### Vectorized NaN handling

```python
clean = df.where(df.notna(), other=None)
```
- Single vectorized pass over all columns
- Faster than `fillna(None)` in some pandas versions

### nsmallest/nlargest

```python
df.nsmallest(10, "speed")  # O(n log k) not O(n log n)
```
- Optimised partial sort — much faster for large DataFrames

---

## Next Steps

KPIs computed in Gold! Let's understand the Transfer Agents → **[07-TRANSFER-AGENTS.md](07-TRANSFER-AGENTS.md)**
