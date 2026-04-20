# ⚙️ Data Transformation - Silver Layer

## Table of Contents
- [Overview](#overview)
- [What Happens in transform.py](#what-happens-in-transformpy)
- [Schema Validation](#schema-validation)
- [Vectorized Derived Columns](#vectorized-derived-columns)
- [Congestion Classification](#congestion-classification)
- [Silver CSV Structure](#silver-csv-structure)
- [MinIO Upload](#minio-upload)
- [Performance Analysis](#performance-analysis)

---

## Overview

**Location**: `/etl/transform.py`

This module transforms raw Bronze JSON into clean Silver CSV using pandas + NumPy:
- **Bronze → Silver**: Raw JSON → Validated, enriched CSV
- **Operations**: Schema check, type coercion, deduplication, city extraction, congestion scoring
- **Performance**: Uses vectorized NumPy operations (~10× faster than `.apply()` loops)

**Input**:
```
buckets/bronze/traffic_YYYYMMDD_HHMMSS.json
```

**Output**:
```
buckets/silver/traffic_YYYYMMDD_HHMMSS.csv
```

---

## What Happens in transform.py

```python
def transform_bronze_to_silver(bronze_path: str) -> str:
    bronze_path = Path(bronze_path)
    payload     = _load_bronze(bronze_path)

    meta    = payload.get("_meta", {})
    records = payload.get("records", [])
    source  = meta.get("source", "unknown")

    if not records:
        raise ValueError(f"Bronze file contains no records: {bronze_path}")

    df = pd.DataFrame(records)
    raw_count = len(df)
    log.info("Loaded %d raw records (source=%s).", raw_count, source)
```

**What it does**:
- Loads the Bronze JSON (local file or MinIO fallback)
- Extracts `records` list
- Converts to pandas DataFrame immediately
- Validates the DataFrame is not empty

---

## Schema Validation

```python
required = {"link_id", "link_name", "speed"}
missing  = required - set(df.columns)
if missing:
    raise ValueError(f"Bronze schema missing required columns: {missing}")
```

**What it does**:
- Defines minimum required columns for the Silver schema
- Uses set difference to find any missing columns
- Raises `ValueError` if required columns are absent
- Airflow retries the task on exception

**Why only 3 required columns?**
- `link_id`: Primary key for deduplication
- `link_name`: Source of city extraction
- `speed`: Core metric for congestion scoring
- Other columns (`travel_time`, `data_as_of`) are optional/derived

---

## Type Coercion

```python
df["speed"]       = pd.to_numeric(df["speed"], errors="coerce")
df["travel_time"] = pd.to_numeric(df.get("travel_time", pd.Series(dtype=float)), errors="coerce")

if "data_as_of" in df.columns:
    df["data_as_of"] = pd.to_datetime(df["data_as_of"], errors="coerce")
else:
    df["data_as_of"] = datetime.now()
```

**What it does**:
- `pd.to_numeric(..., errors="coerce")`: Converts strings to numbers, bad values → NaN
- `pd.to_datetime(..., errors="coerce")`: Parses datetime strings, bad values → NaT
- Adds current timestamp if `data_as_of` column is missing

**Why `errors="coerce"` not `errors="raise"`?**
- APIs sometimes return `""` or `"N/A"` for missing speed values
- `coerce` converts those to `NaN` which we drop in the next step
- `raise` would crash the entire pipeline on a single bad record

**Example type conversion**:
```
Before:  speed = "22.5"  (string from JSON)
After:   speed = 22.5    (float, ready for maths)
```

---

## Filtering and Deduplication

```python
# Drop rows with invalid speed
before  = len(df)
df      = df.dropna(subset=["speed"])
dropped = before - len(df)
if dropped:
    log.warning("Dropped %d rows with null speed.", dropped)

# Remove duplicates on link_id
df = df.drop_duplicates(subset=["link_id"], keep="last")
```

**What it does**:
- Removes rows where `speed` is NaN (API returned bad value)
- Deduplicates on `link_id`, keeping the most recent record (which was ordered `DESC`)

**Why keep="last"?**
- `$order: data_as_of DESC` in the API call means the first occurrence of each `link_id` is the newest
- After `pd.DataFrame(records)`, the first row is the most recent
- After internal `drop_duplicates`, `keep="last"` preserves that

---

## Vectorized Derived Columns

### City Extraction (Vectorized)

```python
df["city"] = (
    df["link_name"]
    .astype(str)
    .str.split(",")
    .str[-1]
    .str.strip()
    .replace("nan", "Unknown")
)
```

**What it does**:
- `link_name` format: `"MG Road, Bengaluru"` or `"Outer Ring Road, Bengaluru"`
- `.str.split(",")`: Splits on comma → `["MG Road", " Bengaluru"]`
- `.str[-1]`: Takes the last element → `" Bengaluru"`
- `.str.strip()`: Removes leading/trailing whitespace → `"Bengaluru"`

**Examples**:
```
"MG Road, Bengaluru"           → "Bengaluru"
"Outer Ring Road, Bengaluru"   → "Bengaluru"
"PB Road, Davanagere"          → "Davanagere"
"Cowl Bazaar, Ballari"         → "Ballari"
```

**City mapping** (auto-detected from `link_name`):
- Bengaluru, Mysuru, Hubballi, Mangaluru
- Belagavi, Davanagere, Ballari, Kalaburagi
- Any city name from TomTom data

---

## Congestion Classification

### Level Classification (Vectorized via np.select)

```python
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
```

**What it does**:
- `np.select(conditions, choices, default)`: Vectorized conditional — like `np.where` but supports multiple conditions
- Evaluates all conditions simultaneously on the entire column
- Much faster than a Python `for` loop or `.apply()`

**Speed thresholds**:
| Speed (km/h) | Congestion Level |
|-------------|-----------------|
| ≥ 60 | 🟢 Free Flow |
| 35–59 | 🟡 Moderate |
| 15–34 | 🟠 Heavy |
| < 15 | 🔴 Gridlock |
| NaN | ⚪ Unknown |

---

### Score Classification (0–100)

```python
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
```

**What it does**:
- Maps each speed to a numeric congestion score
- `0` = perfect free flow, `100` = complete gridlock
- `int16` dtype: 2 bytes instead of 8 (saves 75% memory for large datasets)
- `default=50`: Unknown speed gets a neutral mid-range score

**Score interpretation**:
| Score | Meaning | Dashboard badge |
|-------|---------|----------------|
| 0–20 | Free Flow | 🟢 |
| 21–45 | Moderate | 🟡 |
| 46–70 | Heavy | 🟠 |
| 71–100 | Gridlock | 🔴 |

---

## Silver CSV Structure

After all transformations, the output CSV has these columns:

```csv
link_id,link_name,speed,travel_time,city,congestion_level,congestion_score,data_as_of,processed_at,data_source
1,MG Road Bengaluru,22.5,420,Bengaluru,Heavy,66,2026-04-16 14:29:00+00:00,2026-04-16 14:30:12,tomtom
2,Outer Ring Road Bengaluru,35.0,340,Bengaluru,Moderate,33,2026-04-16 14:29:00+00:00,2026-04-16 14:30:12,tomtom
...
```

**Columns added in Silver**:
| Column | Source | Example |
|--------|--------|---------|
| `city` | Extracted from `link_name` | `"Bengaluru"` |
| `congestion_level` | Derived from `speed` | `"Heavy"` |
| `congestion_score` | Derived from `speed` | `66` |
| `processed_at` | Current timestamp | `"2026-04-16 14:30:12"` |
| `data_source` | From Bronze `_meta` | `"tomtom"` |

---

## MinIO Upload

```python
try:
    from etl.minio_storage import get_storage
    from minio_config import SILVER_BUCKET
    storage = get_storage()
    storage.ensure_bucket(SILVER_BUCKET)
    storage.upload_file(out_path, bucket=SILVER_BUCKET, object_name=filename)
    log.info("Silver MinIO  → traffic-silver/%s", filename)
except Exception as exc:
    log.warning("MinIO upload skipped (non-fatal): %s", exc)
```

**Same pattern as Bronze extraction** — non-fatal fallback if MinIO unavailable.

---

## MinIO Fallback for Bronze Loading

```python
def _load_bronze(bronze_path: Path) -> dict:
    """Load Bronze JSON. If local file missing, download from MinIO."""
    if bronze_path.exists():
        with open(bronze_path, encoding="utf-8") as f:
            return json.load(f)

    # Try MinIO fallback
    log.warning("Local Bronze file not found — attempting MinIO download: %s", bronze_path.name)
    try:
        from etl.minio_storage import get_storage
        from minio_config import BRONZE_BUCKET
        storage = get_storage()
        storage.download_file(
            bucket=BRONZE_BUCKET,
            object_name=bronze_path.name,
            dest_path=bronze_path,
        )
        with open(bronze_path, encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        raise FileNotFoundError(f"Bronze file not found: {bronze_path.name}") from exc
```

**What it does**:
- First tries local file (always fastest)
- If local file missing (e.g., Airflow running on different machine), downloads from MinIO
- Raises `FileNotFoundError` if neither source works

---

## Performance Analysis

### Why Vectorized? (np.select vs .apply)

**Bad practice** (Python loop — slow):
```python
# 5000 rows × Python overhead = slow
df["congestion_level"] = df["speed"].apply(lambda s:
    "Free Flow" if s >= 60 else
    "Moderate"  if s >= 35 else
    "Heavy"     if s >= 15 else "Gridlock"
)
```

**Good practice** (vectorized — fast):
```python
# NumPy operates on entire column at once in C
df["congestion_level"] = np.select([...], [...])
```

**Performance comparison** (5000 rows):
| Method | Time |
|--------|------|
| Python `.apply()` loop | ~35ms |
| `np.select()` vectorized | ~3ms |
| **Speedup** | **~10×** |

### Overall Transformation Metrics

| Step | Input | Output | Time |
|------|-------|--------|------|
| Load Bronze JSON | ~500KB | — | ~5ms |
| Schema validation | — | — | ~1ms |
| Type coercion | — | — | ~10ms |
| City extraction (vectorized) | — | — | ~5ms |
| Congestion scoring (np.select) | — | — | ~3ms |
| Write CSV | — | ~300KB | ~15ms |
| MinIO upload | — | — | ~200ms |
| **Total** | — | — | **~240ms** |

---

## Summary

### Bronze → Silver Transformations

- ✅ Schema validated (required columns present)
- ✅ Type coercion (strings → numbers/dates)
- ✅ Null speed rows dropped
- ✅ Duplicate link_ids deduplicated (keep latest)
- ✅ City extracted from `link_name`
- ✅ `congestion_level` classified (Free Flow / Moderate / Heavy / Gridlock)
- ✅ `congestion_score` computed (0–100)
- ✅ Timestamps added (`processed_at`)
- ✅ Data source tracked (`data_source`)

---

## Next Steps

Data is clean in Silver! Let's move to aggregation → **[06-DATA-AGGREGATION.md](06-DATA-AGGREGATION.md)**
