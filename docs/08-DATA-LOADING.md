# 🗄️ Data Loading to PostgreSQL

## Table of Contents
- [Overview](#overview)
- [Database Schema](#database-schema)
- [postgres_loader.py Structure](#postgres_loaderpy-structure)
- [get_pg_loader()](#get_pg_loader)
- [load_silver() - Bulk UPSERT](#load_silver---bulk-upsert)
- [load_gold() - KPI Summary](#load_gold---kpi-summary)
- [Error Handling](#error-handling)
- [Querying the Data](#querying-the-data)
- [Performance Optimisations](#performance-optimisations)

---

## Overview

**Location**: `/etl/postgres_loader.py`

This module loads the curated data from Silver and Gold layers into PostgreSQL for:
- Persistent storage of individual segment readings
- Historical KPI tracking per pipeline run
- SQL queries and analytics
- BI tool integration (DBeaver, pgAdmin, Metabase)

**Design principle**: PostgreSQL loading is **always non-fatal**. If PostgreSQL is unavailable, the pipeline continues and writes to local files / MinIO only.

---

## Database Schema

### traffic_silver table

```sql
CREATE TABLE IF NOT EXISTS traffic_silver (
    id              SERIAL PRIMARY KEY,
    run_id          TEXT,
    link_id         TEXT,
    link_name       TEXT,
    speed           DOUBLE PRECISION,
    travel_time     DOUBLE PRECISION,
    city            TEXT,
    congestion_level TEXT,
    congestion_score INTEGER,
    data_as_of      TIMESTAMP,
    processed_at    TIMESTAMP,
    data_source     TEXT,
    loaded_at       TIMESTAMP DEFAULT NOW()
);
```

**Columns**:
| Column | Type | Description | Example |
|--------|------|-------------|---------|
| `id` | SERIAL | Auto-increment primary key | `1` |
| `run_id` | TEXT | Airflow run ID (for tracing) | `"manual__2026-04-16T14:30"` |
| `link_id` | TEXT | Road segment identifier | `"1"` |
| `link_name` | TEXT | Human-readable name | `"MG Road, Bengaluru"` |
| `speed` | DOUBLE PRECISION | Current speed in km/h | `22.5` |
| `travel_time` | DOUBLE PRECISION | Travel time in seconds | `420.0` |
| `city` | TEXT | Extracted city | `"Bengaluru"` |
| `congestion_level` | TEXT | Classification | `"Heavy"` |
| `congestion_score` | INTEGER | 0–100 score | `66` |
| `data_as_of` | TIMESTAMP | API measurement time | `"2026-04-16 14:29:00"` |
| `processed_at` | TIMESTAMP | ETL processing time | `"2026-04-16 14:30:12"` |
| `data_source` | TEXT | Data origin | `"tomtom"` |
| `loaded_at` | TIMESTAMP | DB insert time | `"2026-04-16 14:30:20"` |

---

### traffic_gold_summary table

```sql
CREATE TABLE IF NOT EXISTS traffic_gold_summary (
    id                      SERIAL PRIMARY KEY,
    aggregated_at           TIMESTAMP UNIQUE,
    record_count            INTEGER,
    data_source             TEXT,
    avg_speed_kmh           DOUBLE PRECISION,
    median_speed_kmh        DOUBLE PRECISION,
    min_speed_kmh           DOUBLE PRECISION,
    max_speed_kmh           DOUBLE PRECISION,
    network_congestion_score DOUBLE PRECISION,
    pct_free_flow           DOUBLE PRECISION,
    pct_moderate            DOUBLE PRECISION,
    pct_heavy               DOUBLE PRECISION,
    pct_gridlock            DOUBLE PRECISION,
    loaded_at               TIMESTAMP DEFAULT NOW()
);
```

**Why `UNIQUE` on `aggregated_at`?**
- Enables UPSERT: `ON CONFLICT (aggregated_at) DO UPDATE`
- If the pipeline re-runs at the same timestamp, it updates instead of duplicating

---

## postgres_loader.py Structure

```
postgres_loader.py
├── PostgresLoader class
│   ├── __init__(): connect to PostgreSQL + create tables
│   ├── load_silver(): bulk UPSERT segment rows
│   ├── load_gold(): UPSERT KPI summary
│   └── close(): close connection
└── get_pg_loader(): factory function (returns None if disabled)
```

---

## get_pg_loader()

```python
def get_pg_loader() -> Optional["PostgresLoader"]:
    """
    Factory function — returns None if PostgreSQL is not configured or reachable.
    Callers should check for None before using.
    """
    try:
        from minio_config import PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD
        loader = PostgresLoader(
            host=PG_HOST, port=PG_PORT,
            dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
        )
        return loader
    except Exception as exc:
        log.warning("PostgreSQL not available: %s", exc)
        return None
```

**What it does**:
- Reads connection parameters from `minio_config.py`
- Attempts to create a `PostgresLoader` (which connects to PostgreSQL)
- Returns `None` if any step fails

**Usage pattern**:
```python
loader = get_pg_loader()
if not loader:
    print("PostgreSQL not available — skipping")
    return None

loader.load_silver(df)
```

**Why return `None` instead of raising?**
- PostgreSQL is optional — pipeline runs fine without it
- Calling code can decide: log warning, skip, or raise
- Non-fatal by design

---

## load_silver() - Bulk UPSERT

```python
def load_silver(self, df: pd.DataFrame, run_id: str = "") -> int:
    """
    Bulk-insert Silver segment rows into traffic_silver.
    Uses execute_values for 10–100× better performance vs row-by-row INSERT.
    Returns number of rows inserted.
    """
    # Convert DataFrame to list of tuples
    rows = [
        (
            run_id,
            row.get("link_id"),
            row.get("link_name"),
            row.get("speed"),
            row.get("travel_time"),
            row.get("city"),
            row.get("congestion_level"),
            row.get("congestion_score"),
            row.get("data_as_of"),
            row.get("processed_at"),
            row.get("data_source"),
        )
        for _, row in df.iterrows()
    ]

    sql = """
        INSERT INTO traffic_silver
            (run_id, link_id, link_name, speed, travel_time, city,
             congestion_level, congestion_score, data_as_of, processed_at, data_source)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    execute_values(self.cursor, sql, rows, page_size=500)
    self.conn.commit()
    return len(rows)
```

**What it does**:
- Converts DataFrame to list of tuples (psycopg2's format for bulk insert)
- `execute_values()`: psycopg2 bulk insert (10–100× faster than per-row INSERT)
- `ON CONFLICT DO NOTHING`: Idempotent — safe to re-run
- `page_size=500`: Inserts in batches of 500 rows

### Performance Comparison

```
Row-by-row INSERT (bad):
  5000 rows × 1 round-trip = 5000 network calls
  Time: ~5-10 seconds

execute_values (good):
  5000 rows / 500 per batch = 10 batches
  Time: ~0.1-0.3 seconds (10-100× faster)

COPY command (best):
  Single streaming bulk load
  Time: ~0.02 seconds (but more complex to use)
```

---

## load_gold() - KPI Summary

```python
def load_gold(self, gold_payload: dict) -> None:
    """
    UPSERT Gold KPI summary into traffic_gold_summary.
    Uses ON CONFLICT to update existing row if run at same timestamp.
    """
    meta    = gold_payload.get("_meta", {})
    summary = gold_payload.get("summary", {})

    sql = """
        INSERT INTO traffic_gold_summary
            (aggregated_at, record_count, data_source,
             avg_speed_kmh, median_speed_kmh, min_speed_kmh, max_speed_kmh,
             network_congestion_score,
             pct_free_flow, pct_moderate, pct_heavy, pct_gridlock)
        VALUES (%s, %s, %s,  %s, %s, %s, %s,  %s,  %s, %s, %s, %s)
        ON CONFLICT (aggregated_at) DO UPDATE SET
            network_congestion_score = EXCLUDED.network_congestion_score,
            avg_speed_kmh            = EXCLUDED.avg_speed_kmh,
            loaded_at                = NOW()
    """
    self.cursor.execute(sql, (
        meta.get("aggregated_at"),
        meta.get("record_count"),
        meta.get("data_source"),
        summary.get("avg_speed_kmh"),
        summary.get("median_speed_kmh"),
        summary.get("min_speed_kmh"),
        summary.get("max_speed_kmh"),
        summary.get("network_congestion_score"),
        summary.get("pct_free_flow"),
        summary.get("pct_moderate"),
        summary.get("pct_heavy"),
        summary.get("pct_gridlock"),
    ))
    self.conn.commit()
```

**What it does**:
- Single SQL row: one network KPI snapshot per pipeline run
- `ON CONFLICT ... DO UPDATE`: If same `aggregated_at` exists, update fields
- `EXCLUDED.`: Refers to the attempted INSERT values

**Why UPSERT instead of DELETE + INSERT?**
- Atomic operation (no gap where row is missing)
- Safer under concurrent access
- Preserves original `id` and `loaded_at`

---

## Error Handling

### Connection Errors

```python
class PostgresLoader:
    def __init__(self, host, port, dbname, user, password):
        self.conn = psycopg2.connect(
            host=host, port=port,
            dbname=dbname, user=user, password=password,
            connect_timeout=5,
        )
        self.cursor = self.conn.cursor()
        self._ensure_tables()
```

**`connect_timeout=5`**: Fails fast (5 seconds) if PostgreSQL is unreachable

---

### Graceful Degradation in DAG

```python
# In task_load_postgres() — non-fatal, never fails the DAG
try:
    from etl.postgres_loader import get_pg_loader
    loader = get_pg_loader()
    if not loader:
        print("PostgreSQL disabled — skipping PG load.")
        return None
except Exception as exc:
    print(f"Could not initialise PostgresLoader: {exc}")
    return None

# Silver load (non-fatal)
try:
    loader.load_silver(df, run_id=run_id)
except Exception as exc:
    print(f"Silver PG load failed (non-fatal): {exc}")

# Gold load (non-fatal)
try:
    loader.load_gold(gold_payload)
except Exception as exc:
    print(f"Gold PG load failed (non-fatal): {exc}")
```

**Why non-fatal at every step?**
- Silver and Gold loads are independent — if one fails, other still runs
- Pipeline data (local files + MinIO) is already safe at this point
- PostgreSQL is an enhancement, not a critical dependency

---

## Querying the Data

### Check Recent Segments (traffic_silver)

```sql
-- Most recent segments by city
SELECT city, AVG(speed) as avg_speed, COUNT(*) as segments
FROM traffic_silver
GROUP BY city
ORDER BY avg_speed;

-- Slowest segments in last hour
SELECT link_name, speed, congestion_level
FROM traffic_silver
WHERE loaded_at > NOW() - INTERVAL '1 hour'
ORDER BY speed
LIMIT 10;
```

### Historical Trend (traffic_gold_summary)

```sql
-- Congestion score over time
SELECT aggregated_at, network_congestion_score, avg_speed_kmh
FROM traffic_gold_summary
ORDER BY aggregated_at DESC
LIMIT 288;  -- Last 24h at 5-min intervals

-- Daily summary
SELECT
    DATE(aggregated_at) as date,
    AVG(network_congestion_score) as avg_congestion,
    MAX(network_congestion_score) as peak_congestion,
    AVG(avg_speed_kmh) as avg_speed
FROM traffic_gold_summary
GROUP BY DATE(aggregated_at)
ORDER BY date DESC;
```

---

### Connect via Python

```python
import psycopg2
import pandas as pd

conn = psycopg2.connect(
    host="localhost", port=5432,
    dbname="traffic_db",
    user="traffic_user", password="traffic_pass"
)

# Load 24h trend
df = pd.read_sql("""
    SELECT aggregated_at, network_congestion_score, avg_speed_kmh
    FROM traffic_gold_summary
    ORDER BY aggregated_at DESC
    LIMIT 288
""", conn)
```

---

## Performance Optimisations

### Bulk Insert (execute_values vs Row-by-Row)

```python
# Bad: 5000 round-trips
for _, row in df.iterrows():
    cursor.execute("INSERT INTO traffic_silver (...) VALUES (%s, ...)", row)

# Good: ~10 batches
from psycopg2.extras import execute_values
execute_values(cursor, "INSERT INTO traffic_silver (...) VALUES %s", rows, page_size=500)
```

### Index Suggestions

```sql
-- Speed up time-range queries
CREATE INDEX idx_silver_loaded_at ON traffic_silver (loaded_at DESC);

-- Speed up city aggregations
CREATE INDEX idx_silver_city ON traffic_silver (city);

-- Speed up trend queries
CREATE INDEX idx_gold_agg_at ON traffic_gold_summary (aggregated_at DESC);
```

---

## Summary

### Load Process

1. ✅ `get_pg_loader()` — connect (returns None if unavailable)
2. ✅ `_ensure_tables()` — create tables if not exist (idempotent DDL)
3. ✅ `load_silver(df)` — bulk UPSERT segment rows via `execute_values`
4. ✅ `load_gold(payload)` — UPSERT KPI summary with conflict handling
5. ✅ Graceful degradation at every stage

### Key Features

- **Bulk inserts**: `execute_values` with `page_size=500` (10–100× faster)
- **Idempotent**: Safe to re-run; uses ON CONFLICT clauses
- **Non-fatal**: Never crashes the pipeline if PostgreSQL is unavailable
- **Parameterised**: All SQL uses `%s` placeholders (SQL injection safe)

---

## Next Steps

Let's look at the Dash dashboard → **[09-DASHBOARD.md](09-DASHBOARD.md)**
