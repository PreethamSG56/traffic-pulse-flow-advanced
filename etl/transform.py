"""
etl/transform.py  ─  SILVER Layer
────────────────────────────────────────────────────────────────────────────────
Responsibility: Read a Bronze JSON file (local or MinIO), validate schema,
clean and enrich the data, then write a clean CSV to the Silver bucket
(local + MinIO).

Input : buckets/bronze/traffic_YYYYMMDD_HHMMSS.json  (or MinIO)
Output: buckets/silver/traffic_YYYYMMDD_HHMMSS.csv   (+ MinIO)
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

# ── Paths ─────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SILVER_DIR   = PROJECT_ROOT / "buckets" / "silver"

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [TRANSFORM] %(message)s")
log = logging.getLogger(__name__)


# ── City detection ─────────────────────────────────────────────────────────────
def _detect_city(name: str) -> str:
    """Extract city from link_name format 'Landmark, City'"""
    if pd.isna(name) or not isinstance(name, str):
        return "Unknown"
    parts = name.split(",")
    if len(parts) > 1:
        return parts[-1].strip()
    return name.strip()


def _congestion_label(speed: float) -> str:
    """Classify based on km/h"""
    if pd.isna(speed): return "Unknown"
    if speed >= 60:    return "Free Flow"
    if speed >= 35:    return "Moderate"
    if speed >= 15:    return "Heavy"
    return "Gridlock"


def _congestion_score(speed: float) -> int:
    """0 (free) → 100 (gridlock) per segment (km/h thresholds)."""
    if pd.isna(speed): return 50
    if speed >= 60:    return 0
    if speed >= 35:    return 33
    if speed >= 15:    return 66
    return 100


# ── Helper: load bronze JSON (local with MinIO fallback) ──────────────────────
def _load_bronze(bronze_path: Path) -> dict:
    """
    Load the Bronze JSON payload.  If the local file does not exist, attempt
    to download it from MinIO using the filename as the object key.
    """
    if bronze_path.exists():
        with open(bronze_path, encoding="utf-8") as f:
            return json.load(f)

    # Try MinIO fallback
    log.warning("Local Bronze file not found — attempting MinIO download: %s", bronze_path.name)
    try:
        from etl.minio_storage import get_storage
        from minio_config import BRONZE_BUCKET
        storage = get_storage()
        bronze_path.parent.mkdir(parents=True, exist_ok=True)
        storage.download_file(
            bucket      = BRONZE_BUCKET,
            object_name = bronze_path.name,
            dest_path   = bronze_path,
        )
        with open(bronze_path, encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        raise FileNotFoundError(
            f"Bronze file not found locally or in MinIO: {bronze_path.name}"
        ) from exc


# ── Core transformation ───────────────────────────────────────────────────────
def transform_bronze_to_silver(bronze_path: str) -> str:
    """
    Read a Bronze JSON file, clean & enrich it, write a Silver CSV locally
    and upload to MinIO.

    Parameters
    ----------
    bronze_path : str
        Absolute path to the bronze JSON file produced by extract.py.

    Returns
    -------
    str
        Absolute path to the written silver CSV file.
    """
    bronze_path = Path(bronze_path)
    log.info("Reading Bronze file: %s", bronze_path.name)

    payload = _load_bronze(bronze_path)

    meta    = payload.get("_meta", {})
    records = payload.get("records", [])
    source  = meta.get("source", "unknown")

    if not records:
        raise ValueError(f"Bronze file contains no records: {bronze_path}")

    df = pd.DataFrame(records)
    raw_count = len(df)
    log.info("Loaded %d raw records (source=%s).", raw_count, source)

    # ── Schema validation ─────────────────────────────────────────────────────
    required = {"link_id", "link_name", "speed"}
    missing  = required - set(df.columns)
    if missing:
        raise ValueError(f"Bronze schema missing required columns: {missing}")

    # ── Type coercion ─────────────────────────────────────────────────────────
    df["speed"]       = pd.to_numeric(df["speed"], errors="coerce")
    df["travel_time"] = pd.to_numeric(df.get("travel_time", pd.Series(dtype=float)), errors="coerce")

    if "data_as_of" in df.columns:
        df["data_as_of"] = pd.to_datetime(df["data_as_of"], errors="coerce")
    else:
        df["data_as_of"] = datetime.now()

    # ── Drop rows with invalid speed ──────────────────────────────────────────
    before  = len(df)
    df      = df.dropna(subset=["speed"])
    dropped = before - len(df)
    if dropped:
        log.warning("Dropped %d rows with null speed.", dropped)

    # ── Remove duplicates on link_id ──────────────────────────────────────────
    df = df.drop_duplicates(subset=["link_id"], keep="last")

    # ── Derived columns (vectorized — ~10× faster than .apply()) ────────────
    # City: take the last comma-delimited segment of link_name
    df["city"] = (
        df["link_name"]
        .astype(str)
        .str.split(",")
        .str[-1]
        .str.strip()
        .replace("nan", "Unknown")
    )

    # Congestion label via np.select (no Python-loop overhead)
    _spd = df["speed"]
    df["congestion_level"] = np.select(
        [
            _spd >= 60,
            (_spd >= 35) & (_spd < 60),
            (_spd >= 15) & (_spd < 35),
            _spd < 15,
        ],
        ["Free Flow", "Moderate", "Heavy", "Gridlock"],
        default="Unknown",
    )

    # Congestion score 0–100 via np.select
    df["congestion_score"] = np.select(
        [
            _spd >= 60,
            (_spd >= 35) & (_spd < 60),
            (_spd >= 15) & (_spd < 35),
            _spd < 15,
        ],
        [0, 33, 66, 100],
        default=50,
    ).astype("int16")

    df["processed_at"] = datetime.now().isoformat()
    df["data_source"]  = source

    # ── Select output columns ─────────────────────────────────────────────────
    out_cols = [
        "link_id", "link_name", "speed", "travel_time",
        "city", "congestion_level", "congestion_score",
        "data_as_of", "processed_at", "data_source",
    ]
    df = df[[c for c in out_cols if c in df.columns]]

    # ── Write Silver CSV locally ───────────────────────────────────────────────
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    stem     = bronze_path.stem          # e.g. "traffic_20240330_114200"
    filename = f"{stem}.csv"
    out_path = SILVER_DIR / filename

    df.to_csv(out_path, index=False)
    log.info(
        "Silver local → %s  (%d/%d records kept)",
        out_path, len(df), raw_count,
    )

    # ── Upload to MinIO ────────────────────────────────────────────────────────
    try:
        from etl.minio_storage import get_storage
        from minio_config import SILVER_BUCKET
        storage = get_storage()
        storage.ensure_bucket(SILVER_BUCKET)
        storage.upload_file(out_path, bucket=SILVER_BUCKET, object_name=filename)
        log.info("Silver MinIO  → traffic-silver/%s", filename)
    except Exception as exc:
        log.warning("MinIO upload skipped (non-fatal): %s", exc)

    # ── Load into PostgreSQL (non-fatal) ──────────────────────────────────────
    try:
        from etl.postgres_loader import get_pg_loader
        loader = get_pg_loader()
        if loader:
            loader.load_silver(df)
            log.info("Silver PG     → traffic_silver (%d rows)", len(df))
    except Exception as exc:
        log.warning("PostgreSQL Silver load skipped (non-fatal): %s", exc)

    return str(out_path)


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python -m etl.transform <bronze_file_path>")
        sys.exit(1)
    result = transform_bronze_to_silver(sys.argv[1])
    print(f"\n✅ Silver file: {result}")
