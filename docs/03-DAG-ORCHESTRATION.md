# 🔄 DAG Orchestration with Apache Airflow

## Table of Contents
- [Overview](#overview)
- [What is Apache Airflow?](#what-is-apache-airflow)
- [DAG File Structure](#dag-file-structure)
- [Default Arguments](#default-arguments)
- [DAG Definition](#dag-definition)
- [Task Definitions](#task-definitions)
- [Task Dependencies](#task-dependencies)
- [Execution Flow](#execution-flow)

---

## Overview

**Location**: `/dags/traffic_pipeline_dag.py`

This file defines the **Directed Acyclic Graph (DAG)** that orchestrates the entire Karnataka traffic ETL pipeline. Think of it as a recipe that tells Airflow:
- What tasks to run
- In what order
- When to run them (every 5 minutes!)
- What to do if they fail

> **Note**: Airflow requires a Unix-like environment (Linux / WSL2 / Docker). On Windows you can run the pipeline directly with `python -m etl.agent` without Airflow.

---

## What is Apache Airflow?

### Core Concepts

**DAG (Directed Acyclic Graph)**:
- **Directed**: Tasks flow in one direction
- **Acyclic**: No circular dependencies (can't loop back)
- **Graph**: Visualises task relationships

**Example DAG Structure**:
```
     A
    / \
   B   C   ← B and C run in parallel
    \ /
     D     ← D waits for both B and C
```

**Task**:
- A single unit of work (e.g., "extract data from API")
- Can be Python function, bash command, SQL query, etc.

**Operator**:
- Defines what a task does
- `PythonOperator`: Runs Python function ← **we use this**
- `BashOperator`: Runs shell commands

**Scheduler**:
- Monitors all DAGs
- Triggers DAG runs based on schedule
- Queues tasks for execution

**XCom (Cross-Communication)**:
- Mechanism for tasks to share data
- Task A stores a file path → Task B reads it
- Stored in Airflow's metadata database

---

## DAG File Structure

```
traffic_pipeline_dag.py
├── sys.path setup (for project imports)
├── DEFAULT_ARGS (retry policy, owner)
├── SCHEDULE_INTERVAL ("*/5 * * * *")
├── Task functions (5 functions)
│   ├── task_extract()
│   ├── task_bronze_to_silver()
│   ├── task_silver_to_gold()
│   ├── task_verify_gold()
│   └── task_load_postgres()
└── DAG definition + task dependencies
```

---

## Default Arguments

```python
DEFAULT_ARGS = {
    "owner":            "traffic-pipeline",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=1),
}
```

**What it does**:
- Sets default configuration applied to all tasks

**Parameters explained**:

| Parameter | Value | Meaning |
|-----------|-------|---------|
| `owner` | `'traffic-pipeline'` | Metadata label in Airflow UI |
| `depends_on_past` | `False` | Run even if the previous run failed |
| `email_on_failure` | `False` | No email alerts (configure SMTP if needed) |
| `retries` | `1` | Retry failed task once |
| `retry_delay` | `timedelta(minutes=1)` | Wait 1 minute before retry |

**Example retry behaviour**:
```
Task fails at 14:30:00
  ↓
Wait 1 minute
  ↓
Retry #1 at 14:31:00 → succeeds
```

---

## DAG Definition

```python
SCHEDULE_INTERVAL = "*/5 * * * *"   # every 5 minutes
```

**Cron syntax**: `minute hour day month day_of_week`
```
*/5  *  *  *  *
 │   │  │  │  │
 │   │  │  │  └─ Day of week (0–7)
 │   │  │  └──── Month (1–12)
 │   │  └─────── Day of month (1–31)
 │   └────────── Hour (0–23)
 └────────────── Minute (every 5th)
```

**Common schedules**:
| Value | Frequency |
|-------|-----------|
| `"*/5 * * * *"` | Every 5 minutes ← **traffic pipeline** |
| `"@hourly"` | Every hour at :00 |
| `"@daily"` | Every day at 00:00 |
| `None` | Manual trigger only |

---

```python
with DAG(
    dag_id            = "traffic_etl_pipeline",
    description       = "Karnataka Traffic: Bronze → Silver → Gold ETL via Transfer Agents + MinIO",
    default_args      = DEFAULT_ARGS,
    start_date        = days_ago(1),
    schedule_interval = SCHEDULE_INTERVAL,
    catchup           = False,
    max_active_runs   = 1,
    tags              = ["traffic", "etl", "medallion", "minio"],
) as dag:
```

**Parameters explained**:

#### dag_id
```python
dag_id = "traffic_etl_pipeline"
```
- Unique ID shown in Airflow UI
- Used in CLI: `airflow dags trigger traffic_etl_pipeline`
- **Must be unique** across all DAGs

---

#### catchup
```python
catchup = False
```
**If catchup=True**: Airflow runs missed schedules since `start_date`
- Example: DAG paused for 1 day → 288 missed 5-minute runs queued
- **Dangerous!** Would overwhelm the system

**If catchup=False** (our setting):
- Only schedule runs from now forward
- Ignores missed periods
- **Correct** for real-time pipelines where each run is independent

---

#### max_active_runs
```python
max_active_runs = 1
```
- Only one DAG run can be active at a time
- If a run takes longer than 5 minutes, the next trigger is skipped
- Prevents data race conditions (two runs writing to `latest.json` simultaneously)

---

## Task Definitions

### Task 1: Extract → Bronze

```python
def task_extract(**context):
    """
    STEP 1 — Extract raw traffic data → Bronze bucket (local + MinIO).
    Pushes the bronze file path to XCom for the next task.
    """
    from etl.extract import extract_raw_traffic
    bronze_path = extract_raw_traffic(retries=2)
    context["ti"].xcom_push(key="bronze_path", value=bronze_path)
    return bronze_path
```

**What it does**:
- Imports `extract_raw_traffic` lazily (inside function = avoids circular imports)
- Calls `extract_raw_traffic(retries=2)` — tries TomTom → NYC API → Sample data
- Stores the file path in XCom so the next task can read it

**XCom data flow**:
```
task_extract() pushes: bronze_path = "buckets/bronze/traffic_20260416_143000.json"
                             ↓
                    XCom (in Airflow PostgreSQL DB)
                             ↓
task_bronze_to_silver() pulls it
```

---

### Task 2: Bronze → Silver

```python
def task_bronze_to_silver(**context):
    from etl.agent import BronzeToSilverAgent

    bronze_path = context["ti"].xcom_pull(
        task_ids="t1_extract", key="bronze_path"
    )
    if not bronze_path:
        raise ValueError("XCom: no bronze_path received from t1_extract")

    agent       = BronzeToSilverAgent()
    silver_path = agent.run(bronze_path)

    context["ti"].xcom_push(key="silver_path", value=silver_path)
    context["ti"].xcom_push(key="b2s_status",  value=agent.status())
    return silver_path
```

**What it does**:
- Pulls `bronze_path` from XCom (set by Task 1)
- Creates `BronzeToSilverAgent` and runs transformation
- Stores both `silver_path` and agent status in XCom

**Guard clause**:
```python
if not bronze_path:
    raise ValueError("XCom: no bronze_path received from t1_extract")
```
- Fails fast if XCom data is missing
- Task fails → Airflow marks as failed → retry kicks in

---

### Task 3: Silver → Gold

```python
def task_silver_to_gold(**context):
    from etl.agent import SilverToGoldAgent

    silver_path = context["ti"].xcom_pull(
        task_ids="t2_bronze_to_silver", key="silver_path"
    )
    agent     = SilverToGoldAgent()
    gold_path = agent.run(silver_path)

    context["ti"].xcom_push(key="gold_path",   value=gold_path)
    context["ti"].xcom_push(key="s2g_status",  value=agent.status())
    # Forward silver_path too (needed by t5_load_postgres)
    context["ti"].xcom_push(key="silver_path", value=silver_path)
    return gold_path
```

**What it does**:
- Pulls `silver_path` from Task 2
- Runs `SilverToGoldAgent` to aggregate KPIs
- Pushes `gold_path` for Tasks 4 and 5

---

### Task 4: Verify Gold (parallel)

```python
def task_verify_gold(**context):
    gold_path = context["ti"].xcom_pull(
        task_ids="t3_silver_to_gold", key="gold_path"
    )
    # Try MinIO first, then local fallback
    # Content validation: check required keys and record_count > 0
    required_keys = {"_meta", "summary", "congestion_distribution",
                     "city_stats", "top_segments", "all_segments"}
    missing = required_keys - set(gold.keys())
    if missing:
        raise ValueError(f"Gold JSON missing keys: {missing}")
    if gold["_meta"].get("record_count", 0) == 0:
        raise ValueError("Gold file has 0 records!")
```

**What it does**:
- Reads Gold JSON from MinIO (with local fallback)
- Validates that all required top-level keys exist
- Validates that records were actually processed
- Raises exception if anything is wrong → Airflow retries

**Why validate?**
- Catches silent failures (empty files, missing fields)
- Ensures dashboard never reads corrupt Gold data

---

### Task 5: Load PostgreSQL (parallel)

```python
def task_load_postgres(**context):
    # Pulls paths from Task 3 (not Task 4 — parallel)
    gold_path   = ti.xcom_pull(task_ids="t3_silver_to_gold", key="gold_path")
    silver_path = ti.xcom_pull(task_ids="t3_silver_to_gold", key="silver_path")

    loader = get_pg_loader()
    if not loader:
        print("PostgreSQL not configured — skipping.")
        return None

    # Load Silver rows
    df = pd.read_csv(silver_path)
    loader.load_silver(df, run_id=run_id)

    # Load Gold summary
    with open(gold_path) as f:
        gold = json.load(f)
    loader.load_gold(gold)
```

**What it does**:
- Runs **in parallel** with Task 4 (both depend on Task 3)
- Loads Silver CSV rows into `traffic_silver` table
- Loads Gold KPIs into `traffic_gold_summary` table
- **Graceful no-op**: If PostgreSQL not configured, prints warning and returns

---

## Task Dependencies

```python
t1_extract >> t2_bronze_to_silver >> t3_silver_to_gold >> [t4_verify_gold, t5_load_postgres]
```

### Dependency Operators

**Sequential: `>>`**
```python
A >> B   # B runs after A completes
```

**Fan-out (parallel): `>> [B, C]`**
```python
A >> [B, C]  # B and C run in parallel after A
```

**Equivalent to**:
```python
A >> B
A >> C
```

---

### Complete Dependency Graph

```
┌──────────────────┐
│    t1_extract    │   Pull from API → Bronze (local + MinIO)
└────────┬─────────┘
         │
         ▼
┌──────────────────────────┐
│  t2_bronze_to_silver     │   BronzeToSilverAgent → Silver (local + MinIO)
└────────┬─────────────────┘
         │
         ▼
┌──────────────────────────┐
│  t3_silver_to_gold       │   SilverToGoldAgent → Gold (local + MinIO)
└────────┬─────────────────┘
         │
    ┌────┴────┐
    │         │
    ▼         ▼
┌────────┐  ┌──────────────────┐
│  t4_   │  │   t5_load_       │
│ verify │  │   postgres       │
│ _gold  │  │  (parallel)      │
└────────┘  └──────────────────┘
```

---

## Execution Flow

### Timeline Example

**00:00** — DAG triggered by Airflow scheduler (every 5 minutes)
- `t1_extract` starts

**00:02** — `t1_extract` completes
- Bronze JSON written to `buckets/bronze/` and MinIO
- `t2_bronze_to_silver` starts

**00:04** — `t2_bronze_to_silver` completes
- Silver CSV written to `buckets/silver/` and MinIO
- `t3_silver_to_gold` starts

**00:12** — `t3_silver_to_gold` completes
- Gold JSON written to `buckets/gold/latest.json` and MinIO
- **Both** `t4_verify_gold` and `t5_load_postgres` start simultaneously

**00:14** — `t4_verify_gold` completes (fast — just reads and validates)

**00:20** — `t5_load_postgres` completes (bulk UPSERT into PostgreSQL)

**Total time**: ~20 seconds (fast because pandas, no Spark startup)

---

### Running Without Airflow (Windows / Quick Test)

While Airflow is excellent for production orchestration, for **local Windows development** the pipeline can be executed via the included batch scripts which wrap `python -m etl.agent`:

**1. Single Run & Dashboard**
```cmd
.\start.bat
```

**2. Continuous 60-Minute Loop**
```cmd
.\start_continuous.bat
```

**3. Direct Python Execution**
```bash
# Extract exactly once without the dashboard
python -m etl.agent
```

If you prefer to integrate it into your own Python code:
```python
from etl.agent import run_full_pipeline

result = run_full_pipeline()
print(f"Pipeline finished in {result['total_duration_s']}s")
```

---

## Next Steps

Now that you understand the DAG, let's explore data extraction → **[04-DATA-EXTRACTION.md](04-DATA-EXTRACTION.md)**
