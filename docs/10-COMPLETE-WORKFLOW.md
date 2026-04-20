# 🔄 Complete Workflow - End-to-End Guide

## Overview

This document ties everything together, showing how data flows through the entire Karnataka Traffic Intelligence Pipeline from a raw API call to an interactive dashboard.

---

## Architecture Recap

```
TomTom / NYC Open Data API
     ↓
[t1_extract] (etl/extract.py)
     ↓
BRONZE (Raw JSON — local + MinIO traffic-bronze)
     ↓
[t2_bronze_to_silver] (BronzeToSilverAgent → etl/transform.py)
     ↓
SILVER (Cleaned CSV — local + MinIO traffic-silver)
     ↓
[t3_silver_to_gold] (SilverToGoldAgent → etl/aggregate.py)
     ↓
GOLD (KPI JSON — local + MinIO traffic-gold/latest.json)
     ↓
     ├─→ [t4_verify_gold] Sanity-check JSON structure
     └─→ [t5_load_postgres] Bulk UPSERT to PostgreSQL
              ↓
        PostgreSQL (traffic_db)
              ↓     also:
GOLD latest.json ─→ Dash Dashboard (app.py)
              ↓
     TrafficIQ Dashboard
     http://localhost:8050
```

---

## Complete Execution Timeline

### Step-by-Step Walkthrough

---

**00:00:00** — **Airflow Scheduler fires** (every 5 minutes)
```
Scheduler checks: has the 5-minute cron passed?
Creates DAG run: traffic_etl_pipeline
Queues first task: t1_extract
```

---

**00:00:01** — **t1_extract STARTS**
```python
# Priority 1: TomTom API
data = _fetch_tomtom()           # fetch_tomtom_traffic.py
# → 31 Karnataka districts × ~5 segments each
# → ~155 segments from TomTom

# Priority 2 (if TomTom fails): NYC Open Data
resp = session.get(NYC_API_URL, params={"$limit": "5000"})
data = resp.json()               # ~4987 segments

# Priority 3 (if NYC fails): Sample data
data = _fetch_sample()           # 12 Karnataka segments

# Build payload
payload = {"_meta": {"source": "tomtom", ...}, "records": data}

# Write locally
out_path = "buckets/bronze/traffic_20260416_143000.json"
json.dump(payload, open(out_path, "w"))

# Upload to MinIO (if enabled)
storage.upload_file(out_path, bucket="traffic-bronze", ...)

# Push to XCom
context["ti"].xcom_push(key="bronze_path", value=str(out_path))
```

**Duration**: 1–5 seconds  
**Output**: `buckets/bronze/traffic_20260416_143000.json` + MinIO

---

**00:00:06** — **t1_extract COMPLETES** → **t2_bronze_to_silver STARTS**
```python
# Pull bronze_path from XCom
bronze_path = "buckets/bronze/traffic_20260416_143000.json"

# Create agent (stateful, tracks timing)
agent = BronzeToSilverAgent()

# Run transformation
silver_path = agent.run(bronze_path)
# Inside:
#   ① Load JSON
#   ② Schema validation (link_id, link_name, speed required)
#   ③ Type coercion (speed: "22.5" → 22.5)
#   ④ Drop null speed rows
#   ⑤ Deduplicate on link_id
#   ⑥ Extract city from link_name (vectorized)
#   ⑦ congestion_level via np.select
#   ⑧ congestion_score 0–100 via np.select
#   ⑨ Write Silver CSV locally
#   ⑩ Upload to MinIO traffic-silver

# Push to XCom
context["ti"].xcom_push(key="silver_path", value=silver_path)
context["ti"].xcom_push(key="b2s_status", value=agent.status())
```

**Duration**: ~0.3 seconds (vectorized pandas, no overhead)  
**Output**: `buckets/silver/traffic_20260416_143000.csv` + MinIO

---

**00:00:07** — **t2 COMPLETES** → **t3_silver_to_gold STARTS**
```python
silver_path = xcom_pull(task_ids="t2_bronze_to_silver", key="silver_path")
agent       = SilverToGoldAgent()
gold_path   = agent.run(silver_path)
# Inside:
#   ① Load Silver CSV (~4987 rows)
#   ② Re-validate numeric types
#   ③ Pre-compute level_counts (shared across all KPIs)
#   ④ _compute_summary() → network KPIs
#   ⑤ _compute_congestion_dist() → {Free Flow:1556, Moderate:2235, ...}
#   ⑥ _compute_city_stats() → per-city avg/median/count
#   ⑦ _compute_congestion_by_city() → city×level matrix
#   ⑧ _speed_histogram() → 20-bin histogram
#   ⑨ _top_segments() → 10 slowest + 10 fastest
#   ⑩ Assemble Gold JSON payload
#   ⑪ Write buckets/gold/latest.json (overwrites)
#   ⑫ Copy to archive/traffic_20260416_143000.json
#   ⑬ Upload latest.json to MinIO traffic-gold
#   ⑭ Upload archive copy to MinIO traffic-gold/archive/

# Push paths to XCom (t4 and t5 both need gold_path)
context["ti"].xcom_push(key="gold_path",   value=gold_path)
context["ti"].xcom_push(key="silver_path", value=silver_path)
```

**Duration**: ~1 second (pure pandas/NumPy, no I/O bottleneck except MinIO upload)  
**Output**: `buckets/gold/latest.json` + archive + MinIO

---

**00:00:08** — **t3 COMPLETES** → **t4 + t5 START IN PARALLEL**

---

### Branch A: t4_verify_gold

```python
gold_path = xcom_pull(task_ids="t3_silver_to_gold", key="gold_path")

# Try MinIO first
storage = get_storage()
if storage.object_exists("traffic-gold", "latest.json"):
    raw  = storage.get_bytes("traffic-gold", "latest.json")
    gold = json.loads(raw)
    print("✅ Gold verified from MinIO")
else:
    # Fallback to local
    gold = json.load(open(gold_path))
    print("✅ Gold verified from local filesystem")

# Content checks
required_keys = {"_meta", "summary", "congestion_distribution",
                 "city_stats", "top_segments", "all_segments"}
missing = required_keys - set(gold.keys())
if missing:
    raise ValueError(f"Gold JSON missing keys: {missing}")

record_count = gold["_meta"].get("record_count", 0)
if record_count == 0:
    raise ValueError("Gold file has 0 records!")

print(f"✅ records={record_count} | avg_speed={gold['summary']['avg_speed_kmh']} km/h")
```

**Duration**: ~0.1 seconds (just reads and validates)  
**Output**: Validation result (no file written)

---

### Branch B: t5_load_postgres (parallel)

```python
gold_path   = xcom_pull("t3_silver_to_gold", "gold_path")
silver_path = xcom_pull("t3_silver_to_gold", "silver_path")

loader = get_pg_loader()
# Returns None if PostgreSQL unavailable → graceful skip

# Load Silver rows (bulk UPSERT)
df = pd.read_csv(silver_path)   # ~4987 rows
loader.load_silver(df, run_id=run_id)
# execute_values() with page_size=500
# ~10 batches of 500 rows each
# Inserts ~4987 rows into traffic_silver

# Load Gold KPI summary
gold = json.load(open(gold_path))
loader.load_gold(gold)
# Single row UPSERT into traffic_gold_summary
# ON CONFLICT (aggregated_at) DO UPDATE
```

**Duration**: ~0.5 seconds (bulk UPSERT)  
**Output**: PostgreSQL rows in `traffic_silver` and `traffic_gold_summary`

---

**00:00:20** — **Both t4 and t5 COMPLETE** → **DAG RUN SUCCESS! 🎉**

---

## Data Transformations Summary

### Bronze → Silver

**Input** (Raw JSON):
```json
{
  "_meta": {"source": "tomtom", "record_count": 4987},
  "records": [
    {"link_id": "1", "link_name": "MG Road, Bengaluru", "speed": "22.5", "travel_time": "420"}
  ]
}
```

**Transformations**:
- String `"22.5"` → float `22.5`
- `"MG Road, Bengaluru"` → city: `"Bengaluru"`
- speed `22.5` → congestion_level: `"Heavy"`, congestion_score: `66`
- Null speed rows removed
- Duplicate link_ids removed

**Output** (Clean CSV):
```csv
link_id,link_name,speed,travel_time,city,congestion_level,congestion_score,data_as_of,processed_at,data_source
1,MG Road Bengaluru,22.5,420.0,Bengaluru,Heavy,66,2026-04-16 14:29:00,2026-04-16 14:30:07,tomtom
```

---

### Silver → Gold

**Input** (Cleaned CSV, ~4987 rows)

**Transformations**:
- Aggregate: avg speed, median, min, max
- Compute: network congestion score
- Group by city → per-city stats
- Count by congestion level → distribution
- Find top 10 slowest / fastest segments
- Build speed histogram (20 bins)

**Output** (Aggregated JSON):
```json
{
  "_meta": {"record_count": 4987, "data_source": "tomtom"},
  "summary": {
    "avg_speed_kmh": 38.42,
    "network_congestion_score": 42.7,
    "pct_free_flow": 31.2
  },
  "city_stats": [
    {"city": "Bengaluru", "avg_speed": 26.3, "segments": 487},
    {"city": "Mysuru",    "avg_speed": 44.2, "segments": 98}
  ],
  "top_segments": {
    "slowest": [{"link_name": "Cowl Bazaar, Ballari", "speed": 8.3}],
    "fastest": [{"link_name": "Ring Road, Mysuru", "speed": 76.4}]
  }
}
```

---

### Gold → PostgreSQL

**Input**: latest.json + Silver CSV  
**Output**: Database tables

```sql
-- traffic_silver: 4987 rows per run
SELECT COUNT(*) FROM traffic_silver
WHERE loaded_at > NOW() - INTERVAL '5 minutes';
-- → 4987

-- traffic_gold_summary: 1 row per run
SELECT aggregated_at, network_congestion_score, avg_speed_kmh
FROM traffic_gold_summary
ORDER BY aggregated_at DESC
LIMIT 5;
-- → Last 5 five-minute snapshots
```

---

### Gold → Dashboard

**Input**: `buckets/gold/latest.json`  
**Displayed**:

| Chart | Data Source | Update Frequency |
|-------|-------------|-----------------|
| Gauge | `summary.network_congestion_score` | Every 60s |
| Donut | `congestion_distribution` | Every 60s |
| City bar | `city_stats` | Every 60s |
| Histogram | `speed_histogram` | Every 60s |
| Segments | `top_segments` / `all_segments` | Every 60s |
| Trend | Historical archive files | Every 60s |

---

## Error Handling Throughout

### Scenario 1: TomTom API down
```
t1_extract:
  TomTom fails → warning logged
  Falls back to NYC Open Data → succeeds
  source = "nyc_open_data" in Bronze _meta
```

### Scenario 2: All APIs down  
```
t1_extract:
  TomTom fails → NYC fails × 2 → falls back to sample
  source = "sample" in Bronze _meta
  Pipeline continues with 12 Karnataka sample segments
```

### Scenario 3: MinIO down
```
Each ETL step:
  Local file written successfully
  MinIO upload attempted → fails
  Warning logged: "MinIO upload skipped (non-fatal)"
  Pipeline continues — local files are the primary artifact
```

### Scenario 4: PostgreSQL down
```
t5_load_postgres:
  get_pg_loader() returns None
  Print: "PostgreSQL disabled — skipping"
  Task completes successfully (not a failure)
```

### Scenario 5: Task fails (unexpected error)
```
Airflow:
  Task marked as failed
  retry_delay=1 minute → retry after 1 min
  Max retries=1 → if retry fails, DAG run fails
  Next scheduled run at T+5min tries fresh
```

---

## Manual Operations

### Trigger Pipeline Manually

**Via Airflow UI**:
1. Navigate to http://localhost:8080
2. Find `traffic_etl_pipeline`
3. Click ▶️ play → "Trigger DAG"

**Via Airflow CLI**:
```bash
docker exec airflow-scheduler airflow dags trigger traffic_etl_pipeline
```

**Via Python (no Airflow)**:
```bash
python -m etl.agent
```

**Via Dashboard**:
1. Open http://localhost:8050
2. Click ⚙️ Pipeline tab
3. Click "▶ Run Pipeline"

---

### Re-run a Single Task

```bash
docker exec airflow-scheduler airflow tasks clear \
  traffic_etl_pipeline \
  t2_bronze_to_silver \
  --execution-date 2026-04-16T14:30:00
```

---

### View Historical Data

```bash
# List archive files
ls buckets/gold/archive/

# Read specific archive
python -c "
import json
with open('buckets/gold/archive/traffic_20260416_143000.json') as f:
    g = json.load(f)
print(g['summary'])
"
```

---

## Production Deployment Checklist

**Infrastructure**:
- [ ] Replace `minioadmin:minioadmin` with strong credentials
- [ ] Use HTTPS for MinIO endpoint
- [ ] Move secrets to environment manager (AWS Secrets Manager, HashiCorp Vault)
- [ ] Enable MinIO bucket versioning for audit trail

**TomTom API**:
- [ ] Obtain production API key (free tier: 2,500 requests/day)
- [ ] Set `TOMTOM_API_KEY` in production environment
- [ ] Monitor API quota usage

**Airflow**:
- [ ] Use `CeleryExecutor` for parallel task execution
- [ ] Configure email alerts: `email_on_failure: True`
- [ ] Adjust `SCHEDULE_INTERVAL` based on traffic monitoring needs

**PostgreSQL**:
- [ ] Configure connection pooling (PgBouncer)
- [ ] Add indexes on `loaded_at`, `city` columns
- [ ] Set up automated backups

**Dashboard**:
- [ ] Deploy with `gunicorn` instead of `python app.py`
- [ ] Put Nginx reverse proxy in front
- [ ] Enable HTTPS

---

## Performance Summary

### Per-Run Metrics (Typical)

| Task | Duration | Data Volume | Segments |
|------|---------|-------------|---------|
| t1_extract | 2–5s | ~500KB JSON | ~4987 |
| t2_bronze_to_silver | ~0.3s | ~300KB CSV | ~4987 |
| t3_silver_to_gold | ~1s | ~800KB JSON | ~4987 |
| t4_verify_gold | ~0.1s | 0 | — |
| t5_load_postgres | ~0.5s | 4987 rows | — |
| **Total** | **~4–7s** | — | — |

**Key Stats per Run**:
- 5 tasks
- 3 data layers (Bronze → Silver → Gold)
- 5 technologies (Airflow, pandas, MinIO, PostgreSQL, Dash)
- **~20 seconds** total pipeline runtime (including MinIO uploads)
- **~60 seconds** dashboard auto-refresh

---

## Summary

### Pipeline Highlights

- **5 tasks** orchestrated by Airflow
- **3 data layers** (Bronze → Silver → Gold) + PostgreSQL
- **Resilient**: 3-tier API fallback (TomTom → NYC → Sample)
- **Observable**: Airflow UI + Dash Pipeline tab + structured logging
- **Fast**: ~20s total (vectorized pandas, no Spark overhead)
- **Flexible**: Runs with or without MinIO, PostgreSQL, or Airflow

### Key Achievements

✅ **Automated**: Runs every 5 minutes without intervention  
✅ **Resilient**: Never fails completely (fallback sources)  
✅ **Observable**: Comprehensive logging + dashboard monitoring  
✅ **Non-fatal PostgreSQL**: Works without database  
✅ **Agent pattern**: Encapsulated, testable, reusable components  
✅ **Dash dashboard**: Real-time, reactive, filterable UI  

---

## 🎉 Congratulations!

You now understand the complete Karnataka Traffic Intelligence Pipeline from start to finish!

### What You've Learned

1. **Docker infrastructure** — MinIO + PostgreSQL containers
2. **Configuration management** — Environment variables + minio_config.py
3. **Airflow DAG** — 5-task pipeline with parallel fan-out
4. **Data extraction** — Multi-source API with fallback chain
5. **Bronze → Silver** — Vectorized pandas transformation
6. **Silver → Gold** — KPI aggregation with shared pre-computation
7. **Transfer Agents** — Stateful, reusable ETL encapsulation
8. **PostgreSQL loading** — Bulk UPSERT with non-fatal degradation
9. **Dash dashboard** — Reactive callbacks with auto-refresh

### Next Steps

- **Experiment**: Change `SCHEDULE_INTERVAL` to `"@hourly"` for lighter load
- **Extend**: Add more Karnataka cities to `_SAMPLE_RECORDS`
- **Visualise**: Connect DBeaver or Metabase to PostgreSQL for extra dashboards
- **Optimise**: Add TomTom API key for real-time Karnataka traffic
- **Scale**: Add Spark for handling millions of segments per run

**Happy coding! 🚦**
