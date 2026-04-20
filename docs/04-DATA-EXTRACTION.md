# 📥 Data Extraction - Bronze Layer

## Table of Contents
- [Overview](#overview)
- [Data Source Priority](#data-source-priority)
- [extract_raw_traffic() - Main Function](#extract_raw_traffic---main-function)
- [Source 1: TomTom Traffic API](#source-1-tomtom-traffic-api)
- [Source 2: NYC Open Data API](#source-2-nyc-open-data-api)
- [Source 3: Sample Data Fallback](#source-3-sample-data-fallback)
- [Bronze JSON Structure](#bronze-json-structure)
- [MinIO Upload](#minio-upload)
- [Error Handling](#error-handling)
- [Performance](#performance)

---

## Overview

**Location**: `/etl/extract.py`

This module is responsible for pulling raw traffic data from external APIs and persisting it as-is (no transformation) into the Bronze bucket — both locally and in MinIO.

**Key principle of the Bronze layer**: Store data exactly as received from the source. Never alter the raw payload. This enables reprocessing if the transformation logic changes.

**Output**:
```
Local:  buckets/bronze/traffic_YYYYMMDD_HHMMSS.json
MinIO:  traffic-bronze/traffic_YYYYMMDD_HHMMSS.json
```

---

## Data Source Priority

The extractor tries data sources in priority order, falling back gracefully:

```
1. TomTom Traffic API   (real-time, requires API key)
         ↓ (if fails)
2. NYC Open Data API    (free, 5000 segments, no key needed)
         ↓ (if fails)
3. Sample Data          (hardcoded Karnataka corridors, always works)
```

This design ensures the pipeline **never stops running**, even without internet access or API keys.

---

## extract_raw_traffic() - Main Function

```python
def extract_raw_traffic(retries: int = 2) -> str:
    """
    Fetch raw traffic data and write it to the Bronze bucket (local + MinIO).

    Source priority:
      1. TomTom Traffic API   (real-time)
      2. NYC Open Data API    (free, full city coverage)
      3. Sample data          (offline fallback)

    Returns: Absolute path to the written local Bronze JSON file.
    """
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
```

**What it does**:
- Creates the local bronze directory if it doesn't exist
- `parents=True`: Creates parent directories too
- `exist_ok=True`: No error if directory already exists

---

```python
    # ── 1. Try TomTom
    data   = _fetch_tomtom()
    source = "tomtom"

    # ── 2. Fallback: NYC Open Data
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

    # ── 3. Fallback: Sample data
    if not data:
        data   = _fetch_sample()
        source = "sample"
```

**What it does**:
- Tries each source in order
- `source` variable tracks which data was used (stored in Bronze JSON for traceability)
- `retries=2`: NYC API is tried up to 2 times with 2-second pauses between attempts

---

## Source 1: TomTom Traffic API

```python
def _fetch_tomtom() -> list | None:
    """Try fetching live data from TomTom (primary source)."""
    try:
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
```

**What it does**:
- Tries to import `fetch_all_locations` from `fetch_tomtom_traffic.py`
- If the import fails (no TomTom module) or call fails (no API key), returns `None`
- Returns list of segment records if successful

**TomTom API** (`fetch_tomtom_traffic.py`):
- Requires `TOMTOM_API_KEY` environment variable
- Fetches real-time traffic flow for 31 Karnataka districts
- Returns speed, free-flow speed, congestion data per segment

**Example TomTom response segment**:
```json
{
  "link_id": "bangalore_mg_road",
  "link_name": "MG Road, Bengaluru",
  "speed": 22.5,
  "travel_time": 420,
  "data_as_of": "2026-04-16T14:30:00Z"
}
```

---

## Source 2: NYC Open Data API

```python
NYC_API_URL = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"

_NYC_PARAMS = {
    "$select": "link_id,link_name,speed,travel_time,data_as_of",
    "$order":  "data_as_of DESC",
    "$limit":  "5000",
}
```

**What it does**:
- NYC Open Data [traffic speed dataset](https://data.cityofnewyork.us/resource/i4gi-tjb9.json)
- Free, public, no API key required
- `$select`: Server-side projection — fetch only 5 columns (cuts payload ~60%)
- `$order DESC`: Get the most recent readings first
- `$limit=5000`: Cap at 5000 segments

**Why NYC data for a Karnataka project?**
- Free, reliable fallback with real traffic data
- Same schema as TomTom output (link_id, speed, etc.)
- Sample data uses Karnataka place names but follows the same structure

---

```python
_SESSION: Optional[requests.Session] = None

def _get_session() -> requests.Session:
    """Return a module-level requests.Session (created once per process)."""
    global _SESSION
    if _SESSION is None:
        _SESSION = requests.Session()
        _SESSION.headers.update({"Accept": "application/json"})
    return _SESSION
```

**What it does**:
- Module-level singleton HTTP session
- **Persistent connection**: Reuses TCP connections across multiple requests (keep-alive)
- **Performance**: ~50ms faster per subsequent request
- Headers pre-set: `Accept: application/json`

---

```python
def _fetch_live() -> Optional[list]:
    session = _get_session()
    resp = session.get(NYC_API_URL, params=_NYC_PARAMS, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    data = resp.json()
    if not data:
        raise ValueError("API returned an empty payload")
    return data
```

**What it does**:
- Uses persistent session for the request
- `raise_for_status()`: Raises exception for HTTP 4xx/5xx responses
- Validates response is not empty

**Common status codes**:
| Code | Meaning | Action |
|------|---------|--------|
| 200 | OK | Success |
| 429 | Too Many Requests | Rate limited — retry with delay |
| 500 | Server Error | API issue — fallback to sample |

---

## Source 3: Sample Data Fallback

```python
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
```

**What it does**:
- 12 hardcoded Karnataka road segments from 8 cities
- Covers Bengaluru, Mysuru, Hubballi, Mangaluru, Belagavi, Davanagere, Ballari, Kalaburagi
- Speed range spans all congestion levels (18–65 km/h)
- `link_name` format: `"Landmark, City"` — city extracted later by transform.py

---

```python
def _fetch_sample() -> list:
    """Return sample records with an injected timestamp."""
    import random
    log.warning("Using SAMPLE DATA (API unavailable).")
    records = []
    now_str = datetime.utcnow().isoformat() + "Z"
    for r in _SAMPLE_RECORDS:
        noise = random.uniform(-2.5, 2.5)
        rec = dict(r)
        rec["speed"]      = str(round(float(r["speed"]) + noise, 1))
        rec["data_as_of"] = now_str
        rec["_source"]    = "sample"
        records.append(rec)
    return records
```

**What it does**:
- Adds `±2.5 km/h` random noise to each speed to simulate realistic variation
- Injects current timestamp so data appears fresh
- Marks each record with `"_source": "sample"` for transparency

**Example with noise**:
```
Original: speed = "22.5"
After noise: speed = "20.3"   (random shift of -2.2)
```

---

## Bronze JSON Structure

```python
payload = {
    "_meta": {
        "ingested_at":  "2026-04-16T14:30:00.123456",
        "source":       "tomtom",        # or "nyc_open_data" or "sample"
        "record_count": 4987,
    },
    "records": [
        {
            "link_id":     "1",
            "link_name":   "MG Road, Bengaluru",
            "speed":       "22.5",
            "travel_time": "420",
            "data_as_of":  "2026-04-16T14:29:00Z"
        },
        # ... 4986 more records
    ]
}
```

**Why wrap in `_meta`?**
- Provides provenance: where did this data come from?
- `source` field enables debugging ("ah, this run used sample data")
- `record_count` for quick validation without parsing all records

---

## MinIO Upload

```python
    try:
        from etl.minio_storage import get_storage
        from minio_config import BRONZE_BUCKET
        storage = get_storage()
        storage.ensure_bucket(BRONZE_BUCKET)
        storage.upload_file(out_path, bucket=BRONZE_BUCKET, object_name=filename)
        log.info("Bronze MinIO  → traffic-bronze/%s", filename)
    except Exception as exc:
        log.warning("MinIO upload skipped (non-fatal): %s", exc)
```

**What it does**:
- Imports inside try/except to gracefully handle missing config
- `get_storage()`: Returns `MinioStorage` or `LocalOnlyStorage` based on `STORAGE_BACKEND`
- `ensure_bucket()`: Creates bucket if it doesn't exist
- `upload_file()`: Uploads local JSON to MinIO
- **Non-fatal**: If MinIO is down, logs a warning and continues

---

## Error Handling

### Retry Behaviour (NYC API)

```
Attempt 1 → HTTP 500 → wait 2s
Attempt 2 → HTTP 500 → fell through to sample
```

### Exception Types

| Exception | Source | Handling |
|-----------|--------|---------|
| `requests.exceptions.Timeout` | NYC API | Retry with 2s delay |
| `requests.exceptions.ConnectionError` | NYC API | Retry with 2s delay |
| `ValueError("empty payload")` | NYC API | Retry |
| `ImportError` | TomTom module | Skip to NYC fallback |
| `botocore.exceptions.*` | MinIO | Warning log, non-fatal |

---

## Performance

### Metrics

| Source | API Calls | Payload Size | Time |
|--------|-----------|-------------|------|
| TomTom | ~31 (one per district) | ~500KB | 2–5s |
| NYC Open Data | 1 (with projection) | ~1MB → ~200KB (projected) | 1–2s |
| Sample Data | 0 | ~2KB | <0.01s |

### Optimisation Applied

**Server-side projection** (reduces payload by ~60%):
```python
"$select": "link_id,link_name,speed,travel_time,data_as_of"
```

Instead of fetching all 15+ columns, only the 5 we need are returned.

**Persistent HTTP session**:
- Reuses TCP connections
- ~50ms faster per request than creating a new connection each time

---

## Next Steps

Data is now stored in the Bronze bucket! Let's move to transformation → **[05-DATA-TRANSFORMATION.md](05-DATA-TRANSFORMATION.md)**
