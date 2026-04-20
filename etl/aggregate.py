"""
etl/aggregate.py  ─  GOLD Layer
────────────────────────────────────────────────────────────────────────────────
Responsibility: Read a Silver CSV (local or MinIO), compute all KPIs, then
write structured JSON to the Gold bucket (local + MinIO).

Input : buckets/silver/traffic_YYYYMMDD_HHMMSS.csv  (or MinIO)
Output: buckets/gold/latest.json          ← always overwritten (dashboard reads this)
        buckets/gold/archive/YYYYMMDD_HHMMSS.json  ← historical copy
        MinIO: traffic-gold/latest.json
        MinIO: traffic-gold/archive/traffic_YYYYMMDD_HHMMSS.json
"""

from __future__ import annotations

import json
import logging
import shutil
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

# ── Paths ─────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
GOLD_DIR     = PROJECT_ROOT / "buckets" / "gold"
ARCHIVE_DIR  = GOLD_DIR / "archive"
LATEST_FILE  = GOLD_DIR / "latest.json"

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [AGGREGATE] %(message)s")
log = logging.getLogger(__name__)


def _safe_val(v):
    """Convert numpy scalars to Python native types for JSON serialisation."""
    if isinstance(v, (np.integer,)):  return int(v)
    if isinstance(v, (np.floating,)): return None if np.isnan(v) else float(v)
    if isinstance(v, float) and np.isnan(v): return None
    return v


def _df_to_records(df: pd.DataFrame) -> list[dict]:
    """
    Convert a DataFrame to a list of JSON-safe dicts.
    Uses vectorized .where() to replace NaN with None in one pass,
    then a single to_dict() call — much faster than per-row iteration.
    """
    # Replace NaN/NaT with None using pandas' own vectorized mask
    clean = df.where(df.notna(), other=None)
    records = clean.to_dict(orient="records")
    # Still need to coerce numpy scalars for json.dumps compatibility
    return [{k: _safe_val(v) for k, v in row.items()} for row in records]


# ── Aggregation logic ─────────────────────────────────────────────────────────
def _compute_summary(df: pd.DataFrame, level_counts: dict) -> dict:
    """
    Compute network-level KPIs.  Accepts a pre-computed level_counts dict
    so we avoid calling value_counts() twice.
    """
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


def _compute_congestion_dist(level_counts: dict) -> list[dict]:
    """Build the distribution list from a pre-computed level_counts dict."""
    order = ["Gridlock", "Heavy", "Moderate", "Free Flow", "Unknown"]
    return [
        {"congestion_level": lvl, "count": int(level_counts.get(lvl, 0))}
        for lvl in order
    ]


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


def _compute_congestion_by_city(df: pd.DataFrame) -> list[dict]:
    grp    = df.groupby(["city", "congestion_level"]).size().reset_index(name="count")
    totals = grp.groupby("city")["count"].transform("sum")
    grp["pct"] = (grp["count"] / totals * 100).round(1)
    return _df_to_records(grp)


def _speed_histogram(df: pd.DataFrame, bins: int = 20) -> dict:
    counts, edges = np.histogram(df["speed"].dropna(), bins=bins)
    return {
        "bin_centers": [round((edges[i] + edges[i+1]) / 2, 1) for i in range(len(counts))],
        "counts":      counts.tolist(),
    }


def _top_segments(df: pd.DataFrame, n: int = 10) -> dict:
    cols    = [c for c in ["link_id", "link_name", "speed", "travel_time",
                            "congestion_level", "city"] if c in df.columns]
    slowest = _df_to_records(df.nsmallest(n, "speed")[cols].reset_index(drop=True))
    fastest = _df_to_records(df.nlargest(n,  "speed")[cols].reset_index(drop=True))
    return {"slowest": slowest, "fastest": fastest}


# ── Helper: load silver CSV (local with MinIO fallback) ───────────────────────
def _load_silver(silver_path: Path) -> pd.DataFrame:
    """Load Silver CSV; download from MinIO if missing locally."""
    if silver_path.exists():
        return pd.read_csv(silver_path)

    log.warning("Local Silver file not found — attempting MinIO download: %s", silver_path.name)
    try:
        from etl.minio_storage import get_storage
        from minio_config import SILVER_BUCKET
        storage = get_storage()
        silver_path.parent.mkdir(parents=True, exist_ok=True)
        storage.download_file(
            bucket      = SILVER_BUCKET,
            object_name = silver_path.name,
            dest_path   = silver_path,
        )
        return pd.read_csv(silver_path)
    except Exception as exc:
        raise FileNotFoundError(
            f"Silver file not found locally or in MinIO: {silver_path.name}"
        ) from exc


# ── Main entry point ──────────────────────────────────────────────────────────
def aggregate_silver_to_gold(silver_path: str) -> str:
    """
    Compute all KPIs from a Silver CSV and write structured JSON to Gold
    (local file + MinIO upload).

    Parameters
    ----------
    silver_path : str
        Absolute path to the silver CSV produced by transform.py.

    Returns
    -------
    str
        Absolute path to the local Gold latest.json file.
    """
    silver_path = Path(silver_path)
    log.info("Reading Silver file: %s", silver_path.name)

    df = _load_silver(silver_path)
    if df.empty:
        raise ValueError(f"Silver file is empty: {silver_path}")

    # Ensure numeric types
    df["speed"]            = pd.to_numeric(df["speed"],            errors="coerce")
    df["travel_time"]      = pd.to_numeric(df.get("travel_time", pd.Series()), errors="coerce")
    df["congestion_score"] = pd.to_numeric(df.get("congestion_score", pd.Series()), errors="coerce")
    df = df.dropna(subset=["speed"])

    log.info("Aggregating %d segments …", len(df))

    # Pre-compute value_counts once and share between summary + dist functions
    level_counts  = df["congestion_level"].value_counts().to_dict()
    aggregated_at = datetime.now().isoformat()

    gold_payload  = {
        "_meta": {
            "aggregated_at": aggregated_at,
            "silver_source": silver_path.name,
            "record_count":  len(df),
            "data_source":   df["data_source"].iloc[0] if "data_source" in df.columns else "unknown",
        },
        "summary":                 _compute_summary(df, level_counts),
        "congestion_distribution": _compute_congestion_dist(level_counts),
        "city_stats":              _compute_city_stats(df),
        "congestion_by_city":      _compute_congestion_by_city(df),
        "speed_histogram":         _speed_histogram(df),
        "top_segments":            _top_segments(df),
        "all_segments":            _df_to_records(
            df.drop(columns=["processed_at", "data_source"], errors="ignore")
              .reset_index(drop=True)
        ),
    }

    # ── Write Gold locally ─────────────────────────────────────────────────────
    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

    timestamp    = datetime.now().strftime("%Y%m%d_%H%M%S")
    archive_name = f"traffic_{timestamp}.json"
    archive_path = ARCHIVE_DIR / archive_name

    with open(LATEST_FILE, "w", encoding="utf-8") as f:
        json.dump(gold_payload, f, indent=2, default=str)

    shutil.copy2(LATEST_FILE, archive_path)
    log.info("Gold   local → %s", LATEST_FILE)
    log.info("Archive local → %s", archive_path)

    # ── Upload to MinIO ────────────────────────────────────────────────────────
    try:
        from etl.minio_storage import get_storage
        from minio_config import GOLD_BUCKET
        storage = get_storage()
        storage.ensure_bucket(GOLD_BUCKET)

        # latest.json (always overwrite)
        storage.upload_file(LATEST_FILE, bucket=GOLD_BUCKET, object_name="latest.json")
        log.info("Gold   MinIO  → traffic-gold/latest.json")

        # archive copy
        storage.upload_file(
            archive_path,
            bucket      = GOLD_BUCKET,
            object_name = f"archive/{archive_name}",
        )
        log.info("Archive MinIO → traffic-gold/archive/%s", archive_name)

    except Exception as exc:
        log.warning("MinIO upload skipped (non-fatal): %s", exc)

    # ── Load Gold summary into PostgreSQL (non-fatal) ─────────────────────────
    try:
        from etl.postgres_loader import get_pg_loader
        loader = get_pg_loader()
        if loader:
            loader.load_gold(gold_payload)
            log.info("Gold PG       → traffic_gold_summary")
    except Exception as exc:
        log.warning("PostgreSQL Gold load skipped (non-fatal): %s", exc)

    return str(LATEST_FILE)


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python -m etl.aggregate <silver_file_path>")
        sys.exit(1)
    result = aggregate_silver_to_gold(sys.argv[1])
    print(f"\n✅ Gold file: {result}")
