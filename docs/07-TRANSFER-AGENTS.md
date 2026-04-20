# 🤖 Transfer Agents - ETL Orchestration

## Table of Contents
- [Overview](#overview)
- [Why Transfer Agents?](#why-transfer-agents)
- [BronzeToSilverAgent](#bronzetosilveragent)
- [SilverToGoldAgent](#silvertogoldagent)
- [run_full_pipeline()](#run_full_pipeline)
- [Agent Status Tracking](#agent-status-tracking)
- [Usage Examples](#usage-examples)

---

## Overview

**Location**: `/etl/agent.py`

This module defines two **Transfer Agent** classes that own the logic of moving data between data lake layers:

```
BronzeToSilverAgent  ─  reads from Bronze, writes to Silver (local + MinIO)
SilverToGoldAgent    ─  reads from Silver, writes to Gold   (local + MinIO)
```

Each agent is **stateful** (tracks last run, file counts, timing) and exposes:
- `agent.run(input_path)` → output_path
- `agent.status()` → dict with timing and metrics

`run_full_pipeline()` chains both agents end-to-end and is the single entry point used by the Airflow DAG and for standalone testing.

---

## Why Transfer Agents?

### Problems They Solve

**Without agents** (procedural code):
```python
# DAG task code directly calls transformation functions
def task_bronze_to_silver(**context):
    df = pd.read_csv(bronze_path)
    df = clean(df)
    df.to_csv(silver_path)
    # No status tracking, no timing, no encapsulation
```

**With agents** (OOP encapsulation):
```python
# DAG task delegates to agent
agent       = BronzeToSilverAgent()
silver_path = agent.run(bronze_path)
print(agent.status())  # {"total_runs": 1, "duration_s": 0.24, ...}
```

### Benefits of Agent Pattern

| Benefit | How |
|---------|-----|
| **Single responsibility** | Each agent owns exactly one data layer transition |
| **Testability** | Agents can be unit-tested independently |
| **Observability** | `status()` provides built-in metrics |
| **Reusability** | Agents work in Airflow DAG, Dash button, or direct CLI |
| **Logging** | Each agent has its own named logger |

---

## BronzeToSilverAgent

```python
class BronzeToSilverAgent:
    """
    Agent responsible for transferring data from the Bronze bucket to Silver,
    applying schema validation and cleaning in transit.
    """
    name = "BronzeToSilverAgent"

    def __init__(self):
        self.log                     = logging.getLogger(self.name)
        self._runs: int              = 0
        self._last_run: Optional[str]    = None
        self._last_input: Optional[str]  = None
        self._last_output: Optional[str] = None
        self._last_duration_s: Optional[float] = None
```

**What it does**:
- Named logger: All log messages are prefixed `[BronzeToSilverAgent]`
- Tracks run count, timestamps, file paths, and duration
- `Optional[str]`: Python type hint — value can be `None` before first run

---

### BronzeToSilverAgent.run()

```python
def run(self, bronze_path: str) -> str:
    """
    Transfer one Bronze file to Silver.

    Parameters:  bronze_path — path to Bronze JSON
    Returns:     silver_path — path to Silver CSV produced
    """
    self.log.info("▶ Starting transfer: Bronze → Silver")
    self.log.info("  Input : %s", bronze_path)

    t0          = time.perf_counter()
    silver_path = transform_bronze_to_silver(bronze_path)
    elapsed     = round(time.perf_counter() - t0, 2)

    self._runs           += 1
    self._last_run        = datetime.utcnow().isoformat()
    self._last_input      = bronze_path
    self._last_output     = silver_path
    self._last_duration_s = elapsed

    self.log.info("✔ Bronze → Silver complete in %.2fs", elapsed)
    self.log.info("  Output: %s", silver_path)
    return silver_path
```

**What it does**:
- Delegates to `transform_bronze_to_silver()` from `etl/transform.py`
- Times the operation with `time.perf_counter()` (high-precision timer)
- Updates all status fields after each run
- Logs start and completion messages

**`time.perf_counter()` vs `time.time()`**:
- `time.time()`: Wall-clock time (affected by system clock adjustments)
- `time.perf_counter()`: High-resolution performance counter (more accurate for short durations)

---

## SilverToGoldAgent

```python
class SilverToGoldAgent:
    """
    Agent responsible for transferring data from the Silver bucket to Gold,
    computing all KPIs and aggregations in transit.
    """
    name = "SilverToGoldAgent"

    def run(self, silver_path: str) -> str:
        self.log.info("▶ Starting transfer: Silver → Gold")
        t0        = time.perf_counter()
        gold_path = aggregate_silver_to_gold(silver_path)
        elapsed   = round(time.perf_counter() - t0, 2)
        # ... update status fields
        self.log.info("✔ Silver → Gold complete in %.2fs", elapsed)
        return gold_path
```

**Same pattern as `BronzeToSilverAgent`** but delegates to `aggregate_silver_to_gold()`.

---

## Agent Status Tracking

```python
def status(self) -> dict:
    return {
        "agent":      self.name,
        "total_runs": self._runs,
        "last_run":   self._last_run,
        "last_input": self._last_input,
        "last_output":self._last_output,
        "duration_s": self._last_duration_s,
    }
```

**What it does**:
- Returns a snapshot of the agent's current state as a Python dict
- Easily serialised to JSON for XCom storage or logging
- `total_runs`: Counts how many times this agent has run (within the same process)

**Example status output**:
```json
{
  "agent":       "BronzeToSilverAgent",
  "total_runs":  1,
  "last_run":    "2026-04-16T14:30:12.456789",
  "last_input":  "/app/buckets/bronze/traffic_20260416_143000.json",
  "last_output": "/app/buckets/silver/traffic_20260416_143000.csv",
  "duration_s":  0.24
}
```

---

## run_full_pipeline()

```python
def run_full_pipeline() -> dict:
    """
    Run the complete ETL pipeline end-to-end:
        [API] → Bronze (local + MinIO)
             → BronzeToSilverAgent → Silver (local + MinIO)
             → SilverToGoldAgent   → Gold   (local + MinIO)
    """
    log = logging.getLogger("Pipeline")
    log.info("=" * 60)
    log.info("  Karnataka Traffic ETL Pipeline  —  %s", datetime.utcnow().isoformat())
    log.info("=" * 60)
```

**What it does**:
- Single entry point for the entire pipeline
- Named logger `"Pipeline"` (separate from agent loggers)
- Prints a header with timestamp for easy log parsing

---

```python
    # Step 1 — Extract → Bronze
    log.info("STEP 1/3  Extract → Bronze")
    t_start     = time.perf_counter()
    bronze_path = extract_raw_traffic()

    # Step 2 — Bronze → Silver via agent
    log.info("STEP 2/3  Bronze → Silver  (BronzeToSilverAgent)")
    b2s_agent   = BronzeToSilverAgent()
    silver_path = b2s_agent.run(bronze_path)

    # Step 3 — Silver → Gold via agent
    log.info("STEP 3/3  Silver → Gold    (SilverToGoldAgent)")
    s2g_agent = SilverToGoldAgent()
    gold_path = s2g_agent.run(silver_path)

    total_elapsed = round(time.perf_counter() - t_start, 2)
```

**What it does**:
- Runs all 3 steps sequentially
- Creates fresh agent instances per run (no state bleeds between runs)
- `t_start` times the entire pipeline including extraction

---

```python
    return {
        "bronze_path":      bronze_path,
        "silver_path":      silver_path,
        "gold_path":        gold_path,
        "total_duration_s": total_elapsed,
        "b2s_agent":        b2s_agent.status(),
        "s2g_agent":        s2g_agent.status(),
    }
```

**What it does**:
- Returns all file paths produced
- Includes both agent status reports
- Used by Airflow XCom and standalone test output

**Example return value**:
```python
{
    "bronze_path":      "buckets/bronze/traffic_20260416_143000.json",
    "silver_path":      "buckets/silver/traffic_20260416_143000.csv",
    "gold_path":        "buckets/gold/latest.json",
    "total_duration_s": 3.14,
    "b2s_agent": {
        "agent":       "BronzeToSilverAgent",
        "total_runs":  1,
        "duration_s":  0.24,
        ...
    },
    "s2g_agent": {
        "agent":       "SilverToGoldAgent",
        "total_runs":  1,
        "duration_s":  0.89,
        ...
    }
}
```

---

## Usage Examples

### 1. Standalone CLI (No Airflow)

```bash
# Run full pipeline from command line
python -m etl.agent
```

```python
# Output:
# ============================================================
#   Karnataka Traffic ETL Pipeline  —  2026-04-16T14:30:00
# ============================================================
# STEP 1/3  Extract → Bronze
# STEP 2/3  Bronze → Silver  (BronzeToSilverAgent)
# ▶ Starting transfer: Bronze → Silver
# ✔ Bronze → Silver complete in 0.24s
# STEP 3/3  Silver → Gold    (SilverToGoldAgent)
# ▶ Starting transfer: Silver → Gold
# ✔ Silver → Gold complete in 0.89s
# ============================================================
#   Pipeline complete in 3.14 s
# ============================================================
```

---

### 2. From Python Script or Jupyter Notebook

```python
from etl.agent import run_full_pipeline

result = run_full_pipeline()
print(f"Complete in {result['total_duration_s']}s")
print(f"Bronze: {result['bronze_path']}")
print(f"Silver: {result['silver_path']}")
print(f"Gold:   {result['gold_path']}")
```

---

### 3. From Dash Dashboard (Run Pipeline Button)

```python
# In app.py — background thread
def _run_pipeline_background():
    from etl.agent import run_full_pipeline
    run_full_pipeline()  # runs in background, doesn't block UI

@callback(Output("pipe-status", "children"), Input("btn-run-pipeline", "n_clicks"))
def run_pipeline(n_clicks):
    if n_clicks:
        threading.Thread(target=_run_pipeline_background, daemon=True).start()
        return "⚙️ Pipeline running in background..."
```

---

### 4. Individual Agent Usage

```python
from etl.agent import BronzeToSilverAgent

agent = BronzeToSilverAgent()

# Run multiple bronze files
for bronze_path in bronze_files:
    silver_path = agent.run(bronze_path)
    print(f"Processed: {silver_path}")

# Check stats
print(agent.status())
# {"total_runs": 3, "duration_s": 0.72, ...}
```

---

## Summary

### Agent Design Principles

1. **Delegate**: Each agent calls one ETL function (not duplicating logic)
2. **Time**: Always measure and record duration
3. **Log**: Named loggers for easy filtering
4. **Track**: State fields updated after every run
5. **Return**: Always return the output path for the next step

### Agent vs DAG Tasks

| Concern | Agent | DAG Task |
|---------|-------|---------|
| ETL logic | ✅ Owns it | ❌ Delegates to agent |
| Timing | ✅ Self-measured | Airflow also measures |
| Status | ✅ Self-reported | XCom stores status dict |
| Portability | ✅ Works anywhere | ❌ Requires Airflow |

---

## Next Steps

Let's look at how data is loaded into PostgreSQL → **[08-DATA-LOADING.md](08-DATA-LOADING.md)**
