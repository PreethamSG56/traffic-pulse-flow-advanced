# ⚙️ Configuration Management - Complete Breakdown

## Table of Contents
- [Overview](#overview)
- [.env File](#env-file)
- [minio_config.py Line-by-Line](#minio_configpy-line-by-line)
- [Storage Backend Selection](#storage-backend-selection)
- [Bucket Names](#bucket-names)
- [PostgreSQL Configuration](#postgresql-configuration)
- [Helper Functions](#helper-functions)
- [Configuration Best Practices](#configuration-best-practices)

---

## Overview

**Location**: `/minio_config.py` and `/.env`

`minio_config.py` is the **single source of truth** for all pipeline configuration:
- MinIO / S3 connection settings
- Medallion bucket names (Bronze, Silver, Gold)
- PostgreSQL connection settings
- TomTom API key
- Storage backend selection (`minio` vs `local`)

All other modules (`etl/extract.py`, `etl/transform.py`, `etl/postgres_loader.py`, `app.py`) import from `minio_config.py` rather than reading environment variables directly.

**Why centralise configuration?**
- Single source of truth — change one file, affects everything
- Easy to change settings without touching ETL code
- Environment-specific settings (dev vs prod)
- Keeps secrets out of source code

---

## .env File

**Location**: `/.env`  (copy from `.env.example`)

```bash
# ── Storage backend ───────────────────────────────────────────────────────────
# "minio"  → write to local buckets/ AND upload to MinIO (requires Docker)
# "local"  → write to local buckets/ only (no Docker or MinIO required)
STORAGE_BACKEND=minio

# ── MinIO / S3 connection (matches docker-compose.yml defaults) ───────────────
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_SECURE=false

# ── TomTom API (primary real-time traffic source) ─────────────────────────────
# TOMTOM_API_KEY=your_api_key_here

# ── PostgreSQL (matches docker-compose.yml postgres service) ──────────────────
POSTGRES_ENABLED=true
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=traffic_db
POSTGRES_USER=traffic_user
POSTGRES_PASSWORD=traffic_pass
```

**Load order**:
1. Python reads `.env` at startup (via `python-dotenv`)
2. Values are injected into `os.environ`
3. `minio_config.py` reads them with `os.getenv(...)`

---

## minio_config.py Line-by-Line

### Import and .env Loading

```python
import os
from dotenv import load_dotenv
load_dotenv(".env")
```

**What it does**:
- `os`: Read environment variables
- `load_dotenv()`: Loads key-value pairs from `.env` file into `os.environ`

**Why python-dotenv?**
- Avoids hardcoding secrets
- Works consistently across Windows, Linux, macOS
- `.env` is typically in `.gitignore` so secrets don't leak to GitHub

---

### Storage Backend

```python
STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "minio").lower()
```

**What it does**:
- `os.getenv("STORAGE_BACKEND", "minio")`: Read variable, defaulting to `"minio"`
- `.lower()`: Normalise to lowercase

**Values**:
| Value | Meaning |
|-------|---------|
| `"minio"` | Files written to `buckets/` AND uploaded to MinIO |
| `"local"` | Files written only to `buckets/` directory on disk |

**Why a local mode?**
- Run the pipeline without Docker at all (no MinIO needed)
- Faster iteration during development
- Useful for CI/CD pipelines that don't have MinIO

---

### MinIO Connection Settings

```python
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY",  "minioadmin")
MINIO_SECURE     = os.getenv("MINIO_SECURE",      "false").lower() == "true"
```

**What it does**:
- Reads MinIO credentials from environment variables
- Defaults to `localhost:9000` and `minioadmin:minioadmin` (Docker default credentials)
- `MINIO_SECURE=false`: Uses plain HTTP (HTTPS in production)

**When to change?**
- Production: `MINIO_ENDPOINT=minio.yourcompany.com`, `MINIO_SECURE=true`
- Airflow containers: use the Docker service name `minio:9000`

---

## Storage Backend Selection

```python
def is_minio_enabled() -> bool:
    """Return True when MinIO uploads should be attempted."""
    return STORAGE_BACKEND == "minio"
```

**What it does**:
- Simple predicate checked before every MinIO operation
- Returns `True` only when `STORAGE_BACKEND=minio`

**Usage throughout ETL**:
```python
# In extract.py
try:
    if is_minio_enabled():
        storage.upload_file(out_path, bucket=BRONZE_BUCKET, object_name=filename)
except Exception as exc:
    log.warning("MinIO upload skipped (non-fatal): %s", exc)
```

**Why non-fatal?**
- Pipeline should never fail just because MinIO is down
- Data is always written locally first
- MinIO upload is a best-effort enhancement

---

## Bucket Names

```python
BRONZE_BUCKET = "traffic-bronze"   # Raw JSON extracts from API
SILVER_BUCKET = "traffic-silver"   # Cleaned, validated CSV
GOLD_BUCKET   = "traffic-gold"     # Aggregated KPI JSON + archive

ALL_BUCKETS = [BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET]
```

**Bucket structure in MinIO**:
```
MinIO
├── traffic-bronze/
│   ├── traffic_20260416_143000.json
│   └── traffic_20260416_150000.json
├── traffic-silver/
│   ├── traffic_20260416_143000.csv
│   └── traffic_20260416_150000.csv
└── traffic-gold/
    ├── latest.json               ← Dashboard reads this
    └── archive/
        ├── traffic_20260416_143000.json
        └── traffic_20260416_150000.json
```

---

## PostgreSQL Configuration

```python
POSTGRES_HOST     = os.getenv("POSTGRES_HOST",     "localhost")
POSTGRES_PORT     = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB       = os.getenv("POSTGRES_DB",       "traffic_db")
POSTGRES_USER     = os.getenv("POSTGRES_USER",     "traffic_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "traffic_pass")

# Enabled when POSTGRES_HOST is set OR POSTGRES_ENABLED=true
_pg_enabled_env = os.getenv("POSTGRES_ENABLED", "").lower()
POSTGRES_ENABLED  = (
    _pg_enabled_env == "true"
    if _pg_enabled_env in ("true", "false")
    else bool(os.getenv("POSTGRES_HOST"))
)
```

**What it does**:
- Reads PostgreSQL connection parameters from environment
- Provides safe defaults matching the Docker Compose setup
- `POSTGRES_ENABLED`: Explicit flag OR auto-detected from `POSTGRES_HOST`

**Connection built from these** (in `postgres_loader.py`):
```python
from minio_config import POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD

conn = psycopg2.connect(
    host=POSTGRES_HOST, port=POSTGRES_PORT,
    dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASSWORD
)
```

**`postgres_loader.py` imports from `minio_config.py`** — single source of truth:
```python
from minio_config import (
    POSTGRES_HOST     as PG_HOST,
    POSTGRES_PORT     as PG_PORT,
    POSTGRES_DB       as PG_DB,
    POSTGRES_USER     as PG_USER,
    POSTGRES_PASSWORD as PG_PASSWORD,
    POSTGRES_ENABLED  as PG_ENABLED,
)
```

---

## Helper Functions

### get_minio_client() — Native SDK

```python
def get_minio_client():
    """Return a cached Minio SDK client (3s connection timeout)."""
    global _minio_client
    if STORAGE_BACKEND != "minio":
        return None
    # ... creates and caches minio.Minio() instance
```

**Used by**: `etl/minio_storage.py` for all Bronze/Silver/Gold upload/download operations.

---

### create_s3_client() — boto3 Compatible

```python
def create_s3_client():
    """
    Create a boto3 S3 client configured to talk to MinIO.
    Compatible with any S3-compatible object store (MinIO, AWS S3, Wasabi, etc.)
    """
    import boto3
    endpoint = f"http://{MINIO_ENDPOINT}"  # adds http:// prefix if missing
    return boto3.client(
        's3',
        endpoint_url          = endpoint,
        aws_access_key_id     = MINIO_ACCESS_KEY,
        aws_secret_access_key = MINIO_SECRET_KEY,
        region_name           = 'us-east-1',
    )
```

**Parameters explained**:

| Parameter | Value | Purpose |
|-----------|-------|---------|
| `'s3'` | Service name | Tell boto3 we want S3 client |
| `endpoint_url` | `http://localhost:9000` | Points at MinIO, not AWS |
| `aws_access_key_id` | `minioadmin` | Authentication |
| `aws_secret_access_key` | `minioadmin` | Authentication |
| `region_name` | `us-east-1` | Required by boto3 (ignored by MinIO) |

**Usage example**:
```python
from minio_config import create_s3_client, BRONZE_BUCKET

s3 = create_s3_client()
s3.put_object(Bucket=BRONZE_BUCKET, Key="traffic_20260416.json", Body=data)
```

---

### is_postgres_enabled()

```python
def is_postgres_enabled() -> bool:
    """Return True if PostgreSQL sink is configured and enabled."""
    return POSTGRES_ENABLED
```

**Used by**: `postgres_loader.py` → `get_pg_loader()` before attempting connection.

---

## Configuration in Practice

### Example: Reading Configuration

```python
from minio_config import (
    STORAGE_BACKEND,
    is_minio_enabled,
    is_postgres_enabled,
    BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET,
    create_s3_client,
    POSTGRES_HOST, POSTGRES_DB,
)

print(f"Storage: {STORAGE_BACKEND}")       # "local" or "minio"
print(f"MinIO:   {is_minio_enabled()}")    # True / False
print(f"Postgres:{is_postgres_enabled()}") # True / False

if is_minio_enabled():
    s3 = create_s3_client()
    s3.put_object(Bucket=BRONZE_BUCKET, Key="file.json", Body=data)
```

---

### Environment-Specific Configuration

**Development (local only — no Docker)**:
```bash
STORAGE_BACKEND=local
POSTGRES_ENABLED=false
```

**Local with full stack** (after `docker compose up -d`):
```bash
STORAGE_BACKEND=minio
MINIO_ENDPOINT=localhost:9000
POSTGRES_ENABLED=true
POSTGRES_HOST=localhost
```

**Production**:
```bash
STORAGE_BACKEND=minio
MINIO_ENDPOINT=minio-prod.yourcompany.com
MINIO_ACCESS_KEY=prod_access_key
MINIO_SECRET_KEY=prod_secret_key
MINIO_SECURE=true
TOMTOM_API_KEY=your_real_api_key
POSTGRES_ENABLED=true
POSTGRES_HOST=prod-postgres.yourcompany.com
POSTGRES_USER=traffic_prod_user
POSTGRES_PASSWORD=very_secret_password
```

---

## Configuration Best Practices

### ✅ Do's

1. **Use environment variables for all secrets**
   ```python
   TOMTOM_API_KEY = os.getenv("TOMTOM_API_KEY")  ✅
   ```

2. **Import from minio_config.py in all modules** (don't re-read env vars)
   ```python
   from minio_config import POSTGRES_HOST, BRONZE_BUCKET  ✅
   ```

3. **Provide safe defaults for local dev**
   ```python
   MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")  ✅
   ```

4. **Fail gracefully when optional services missing**
   ```python
   if is_minio_enabled():
       try:
           upload_to_minio(...)
       except Exception as e:
           log.warning("MinIO unavailable: %s", e)  ✅
   ```

### ❌ Don'ts

1. **Don't hardcode secrets**
   ```python
   API_KEY = "AbCdEf123456"  ❌
   ```

2. **Don't commit `.env` to Git** (add to `.gitignore`)

3. **Don't read env vars outside minio_config.py**
   ```python
   host = os.getenv("POSTGRES_HOST")  # in transform.py — ❌
   # Instead:
   from minio_config import POSTGRES_HOST  # ✅
   ```

---

## Summary

### Key Configuration Variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `STORAGE_BACKEND` | `minio` | `local` or `minio` |
| `MINIO_ENDPOINT` | `localhost:9000` | MinIO API endpoint |
| `MINIO_ACCESS_KEY` | `minioadmin` | MinIO username |
| `MINIO_SECRET_KEY` | `minioadmin` | MinIO password |
| `MINIO_SECURE` | `false` | Use HTTPS? |
| `BRONZE_BUCKET` | `traffic-bronze` | Raw JSON bucket |
| `SILVER_BUCKET` | `traffic-silver` | Cleaned CSV bucket |
| `GOLD_BUCKET` | `traffic-gold` | KPI JSON bucket |
| `TOMTOM_API_KEY` | *(empty)* | Real-time traffic API key |
| `POSTGRES_ENABLED` | auto | Enable PostgreSQL sink |
| `POSTGRES_HOST` | `localhost` | PostgreSQL host |
| `POSTGRES_PORT` | `5432` | PostgreSQL port |
| `POSTGRES_DB` | `traffic_db` | Database name |
| `POSTGRES_USER` | `traffic_user` | DB username |
| `POSTGRES_PASSWORD` | `traffic_pass` | DB password |

### Key Functions

| Function | Purpose |
|----------|---------|
| `is_minio_enabled()` | Returns True when MinIO uploads should happen |
| `is_postgres_enabled()` | Returns True when PostgreSQL sink is active |
| `get_minio_client()` | Returns native Minio SDK client |
| `create_s3_client()` | Returns boto3 S3-compatible client |

---

## Next Steps

Now that you understand configuration, let's explore the DAG orchestration → **[03-DAG-ORCHESTRATION.md](03-DAG-ORCHESTRATION.md)**
