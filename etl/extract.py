"""
etl/extract.py  ─  BRONZE Layer
────────────────────────────────────────────────────────────────────────────────
Responsibility: Pull raw traffic data from the API and persist it as-is (no
transformation) into the Bronze bucket — both locally and in MinIO.

Output:
  Local:  buckets/bronze/traffic_YYYYMMDD_HHMMSS.json
  MinIO:  traffic-bronze/traffic_YYYYMMDD_HHMMSS.json
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

import requests

# ── Persistent HTTP session (keep-alive, re-used across retries) ──────────────
_SESSION: Optional[requests.Session] = None


def _get_session() -> requests.Session:
    """Return a module-level requests.Session (created once per process)."""
    global _SESSION
    if _SESSION is None:
        _SESSION = requests.Session()
        _SESSION.headers.update({"Accept": "application/json"})
    return _SESSION

# ── Paths ────────────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
BRONZE_DIR   = PROJECT_ROOT / "buckets" / "bronze"

# ── API ───────────────────────────────────────────────────────────────────────
NYC_API_URL     = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"
REQUEST_TIMEOUT = 10   # seconds

# Server-side projection — fetch only the 4 columns we actually use + limit rows
# This cuts response size by ~60 % compared to fetching all 15+ columns.
_NYC_PARAMS = {
    "$select": "link_id,link_name,speed,travel_time,data_as_of",
    "$order":  "data_as_of DESC",
    "$limit":  "5000",
}

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [EXTRACT] %(message)s")
log = logging.getLogger(__name__)


# ── Sample data fallback ──────────────────────────────────────────────────────
_SAMPLE_RECORDS = [
    {"link_id": "1",  "link_name": "MG Road, Bengaluru",           "speed": "22.5", "travel_time": "420"},
    {"link_id": "2",  "link_name": "Outer Ring Road, Bengaluru",   "speed": "35.0", "travel_time": "340"},
    {"link_id": "3",  "link_name": "City Palace, Mysuru",          "speed": "42.0", "travel_time": "200"},
    {"link_id": "4",  "link_name": "Ring Road, Mysuru",            "speed": "65.0", "travel_time": "140"},
    {"link_id": "5",  "link_name": "Kittur Rani Circle, Hubballi", "speed": "25.0", "travel_time": "600"},
    {"link_id": "6",  "link_name": "PB Road, Hubballi",            "speed": "55.5", "travel_time": "260"},
    {"link_id": "7",  "link_name": "Hampankatta, Mangaluru",       "speed": "38.0", "travel_time": "80"},
    {"link_id": "8",  "link_name": "MG Road, Mangaluru",           "speed": "45.0", "travel_time": "110"},
    {"link_id": "9",  "link_name": "Bogarves, Belagavi",           "speed": "36.0", "travel_time": "290"},
    {"link_id": "10", "link_name": "PB Road, Davanagere",          "speed": "48.0", "travel_time": "110"},
    {"link_id": "11", "link_name": "Cowl Bazaar, Ballari",         "speed": "18.0", "travel_time": "90"},
    {"link_id": "12", "link_name": "Super Market, Kalaburagi",     "speed": "45.5", "travel_time": "400"},
]


def _fetch_live() -> Optional[list]:
    """Attempt to fetch live data from NYC Open Data API (uses persistent session)."""
    log.info("Requesting live data from NYC Open Data API …")
    session = _get_session()
    resp = session.get(NYC_API_URL, params=_NYC_PARAMS, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    data = resp.json()
    if not data:
        raise ValueError("API returned an empty payload")
    log.info("Received %d raw segments from API.", len(data))
    return data


def _fetch_sample() -> list:
    """Return sample records with an injected timestamp."""
    import random
    log.warning("Using SAMPLE DATA (API unavailable).")
    records = []
    now_str = datetime.utcnow().isoformat() + "Z"
    for r in _SAMPLE_RECORDS:
        noise = random.uniform(-2.5, 2.5)
        rec = dict(r)
        rec["speed"]    = str(round(float(r["speed"]) + noise, 1))
        rec["data_as_of"] = now_str
        rec["_source"]  = "sample"
        records.append(rec)
    return records


def _fetch_tomtom() -> list | None:
    """Try fetching live data from TomTom (primary source)."""
    try:
        import sys
        sys.path.insert(0, str(PROJECT_ROOT))
        from fetch_tomtom_traffic import fetch_all_locations
        log.info("Requesting live data from TomTom Traffic API …")
        data = fetch_all_locations()
        if data:
            log.info("Received %d segments from TomTom.", len(data))
            return data
        log.warning("TomTom returned empty payload.")
    except Exception as exc:
        log.warning("TomTom fetch failed: %s", exc)
    return None


def extract_raw_traffic(retries: int = 2) -> str:
    """
    Fetch raw traffic data and write it to the Bronze bucket (local + MinIO).

    Source priority:
      1. TomTom Traffic API   (real-time)
      2. NYC Open Data API    (free, full city coverage)
      3. Sample data          (offline fallback)

    Returns
    -------
    str
        Absolute path to the written local Bronze JSON file.
    """
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)

    # ── 1. Try TomTom ─────────────────────────────────────────────────────────
    data   = _fetch_tomtom()
    source = "tomtom"

    # ── 2. Fallback: NYC Open Data ─────────────────────────────────────────────
    if not data:
        for attempt in range(1, retries + 1):
            try:
                data   = _fetch_live()
                source = "nyc_open_data"
                break
            except Exception as exc:
                log.warning("NYC API attempt %d/%d failed: %s", attempt, retries, exc)
                if attempt < retries:
                    time.sleep(2)

    # ── 3. Fallback: Sample data ───────────────────────────────────────────────
    if not data:
        data   = _fetch_sample()
        source = "sample"

    # ── Build payload ──────────────────────────────────────────────────────────
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename  = f"traffic_{timestamp}.json"
    out_path  = BRONZE_DIR / filename

    payload = {
        "_meta": {
            "ingested_at":  datetime.now().isoformat(),
            "source":       source,
            "record_count": len(data),
        },
        "records": data,
    }

    # ── Write locally ──────────────────────────────────────────────────────────
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    log.info("Bronze local → %s  (%d records, source=%s)", out_path, len(data), source)

    # ── Upload to MinIO ────────────────────────────────────────────────────────
    try:
        from etl.minio_storage import get_storage
        from minio_config import BRONZE_BUCKET
        storage = get_storage()
        storage.ensure_bucket(BRONZE_BUCKET)
        storage.upload_file(out_path, bucket=BRONZE_BUCKET, object_name=filename)
        log.info("Bronze MinIO  → traffic-bronze/%s", filename)
    except Exception as exc:
        log.warning("MinIO upload skipped (non-fatal): %s", exc)

    return str(out_path)


if __name__ == "__main__":
    path = extract_raw_traffic()
    print(f"\nBronze file: {path}")
