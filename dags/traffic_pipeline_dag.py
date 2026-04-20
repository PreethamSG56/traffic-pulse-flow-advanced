"""
dags/traffic_pipeline_dag.py  ─  Apache Airflow DAG
────────────────────────────────────────────────────────────────────────────────
Orchestrates the full Karnataka traffic ETL pipeline:

  t1_extract          → pull from API, write Bronze (local + MinIO)
  t2_bronze_to_silver → BronzeToSilverAgent cleans data → Silver (local + MinIO)
  t3_silver_to_gold   → SilverToGoldAgent aggregates    → Gold   (local + MinIO)
  t4_verify_gold  ┥   → assert Gold exists in MinIO and has content   (parallel)
  t5_load_postgres └  → bulk-load Silver + Gold KPIs into PostgreSQL  (parallel)

Passes file paths between tasks via Airflow XCom.

Run schedule: every 5 minutes  (change SCHEDULE_INTERVAL as needed)

NOTE: Airflow requires a Unix-like environment (Linux / WSL2 / Docker).
      On Windows, run the pipeline directly instead:
          python -m etl.agent
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

# ─── Make project root importable when Airflow runs from a different cwd ──────
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# ── Default DAG args ──────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner":            "traffic-pipeline",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=1),
}

SCHEDULE_INTERVAL = "*/5 * * * *"   # every 5 minutes


# ─────────────────────────────────────────────────────────────────────────────
# Task functions
# ─────────────────────────────────────────────────────────────────────────────

def task_extract(**context):
    """
    STEP 1 — Extract raw traffic data → Bronze bucket (local + MinIO).
    Pushes the bronze file path to XCom for the next task.
    """
    from etl.extract import extract_raw_traffic
    bronze_path = extract_raw_traffic(retries=2)
    context["ti"].xcom_push(key="bronze_path", value=bronze_path)
    return bronze_path


def task_bronze_to_silver(**context):
    """
    STEP 2 — BronzeToSilverAgent: clean and validate → Silver bucket (local + MinIO).
    Pulls bronze_path from XCom; pushes silver_path to XCom.
    """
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


def task_silver_to_gold(**context):
    """
    STEP 3 — SilverToGoldAgent: aggregate KPIs → Gold bucket (local + MinIO).
    Pulls silver_path from XCom; pushes gold_path to XCom.
    """
    from etl.agent import SilverToGoldAgent

    silver_path = context["ti"].xcom_pull(
        task_ids="t2_bronze_to_silver", key="silver_path"
    )
    if not silver_path:
        raise ValueError("XCom: no silver_path received from t2_bronze_to_silver")

    agent     = SilverToGoldAgent()
    gold_path = agent.run(silver_path)

    context["ti"].xcom_push(key="gold_path",   value=gold_path)
    context["ti"].xcom_push(key="s2g_status",  value=agent.status())
    # Also forward silver_path so t5_load_postgres can access it
    context["ti"].xcom_push(key="silver_path", value=silver_path)
    return gold_path


def task_verify_gold(**context):
    """
    STEP 4 — Sanity check: confirm gold/latest.json exists in MinIO (or locally)
    and is well-formed. Raises an error if validation fails.
    """
    gold_path = context["ti"].xcom_pull(
        task_ids="t3_silver_to_gold", key="gold_path"
    )

    gold = None

    # ── Try MinIO first ───────────────────────────────────────────────────────
    try:
        from minio_config import GOLD_BUCKET, is_minio_enabled
        if is_minio_enabled():
            from etl.minio_storage import get_storage
            storage = get_storage()
            if storage.object_exists(GOLD_BUCKET, "latest.json"):
                raw  = storage.get_bytes(GOLD_BUCKET, "latest.json")
                gold = json.loads(raw.decode("utf-8"))
                print("✅ Gold verified from MinIO (traffic-gold/latest.json)")
    except Exception as exc:
        print(f"⚠️  MinIO verification failed, trying local: {exc}")

    # ── Fallback to local ─────────────────────────────────────────────────────
    if gold is None:
        if not gold_path or not Path(gold_path).exists():
            raise FileNotFoundError(f"Gold file missing locally and in MinIO: {gold_path}")
        with open(gold_path, encoding="utf-8") as f:
            gold = json.load(f)
        print("✅ Gold verified from local filesystem.")

    # ── Content checks ────────────────────────────────────────────────────────
    required_keys = {"_meta", "summary", "congestion_distribution",
                     "city_stats", "top_segments", "all_segments"}
    missing = required_keys - set(gold.keys())
    if missing:
        raise ValueError(f"Gold JSON missing keys: {missing}")

    record_count = gold["_meta"].get("record_count", 0)
    if record_count == 0:
        raise ValueError("Gold file has 0 records — pipeline produced empty output!")

    print(
        f"✅ Gold verification passed | "
        f"records={record_count} | "
        f"avg_speed={gold['summary'].get('avg_speed_kmh')} km/h | "
        f"congestion_score={gold['summary'].get('network_congestion_score')}"
    )
    return gold_path


def task_load_postgres(**context):
    """
    STEP 5 (parallel with t4_verify_gold) — Load Silver rows + Gold KPI summary
    into PostgreSQL using bulk UPSERT.  Gracefully no-ops if Postgres is not
    configured / reachable.
    """
    import json
    from pathlib import Path

    ti         = context["ti"]
    run_id     = context["run_id"]
    gold_path  = ti.xcom_pull(task_ids="t3_silver_to_gold", key="gold_path")
    silver_path = ti.xcom_pull(task_ids="t3_silver_to_gold", key="silver_path")

    try:
        from etl.postgres_loader import get_pg_loader
        loader = get_pg_loader()
        if not loader:
            print("⚠️  PostgreSQL disabled or unavailable — skipping PG load.")
            return None
    except Exception as exc:
        print(f"⚠️  Could not initialise PostgresLoader: {exc}")
        return None

    # ── Load Silver rows ────────────────────────────────────────────────────
    if silver_path and Path(silver_path).exists():
        try:
            import pandas as pd
            df = pd.read_csv(silver_path)
            inserted = loader.load_silver(df, run_id=run_id)
            print(f"✅ Silver → PG: {inserted} rows inserted (run_id={run_id})")
        except Exception as exc:
            print(f"⚠️  Silver PG load failed (non-fatal): {exc}")
    else:
        print("⚠️  Silver file not found — skipping Silver PG load.")

    # ── Load Gold summary ──────────────────────────────────────────────────────
    if gold_path and Path(gold_path).exists():
        try:
            with open(gold_path, encoding="utf-8") as f:
                gold_payload = json.load(f)
            loader.load_gold(gold_payload)
            print("✅ Gold  → PG: traffic_gold_summary upserted.")
        except Exception as exc:
            print(f"⚠️  Gold PG load failed (non-fatal): {exc}")
    else:
        print("⚠️  Gold file not found — skipping Gold PG load.")

    return {"silver_path": silver_path, "gold_path": gold_path}


# ─────────────────────────────────────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────────────────────────────────────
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

    t1_extract = PythonOperator(
        task_id         = "t1_extract",
        python_callable = task_extract,
        doc_md          = "Fetch raw traffic data → Bronze (local + MinIO)",
    )

    t2_bronze_to_silver = PythonOperator(
        task_id         = "t2_bronze_to_silver",
        python_callable = task_bronze_to_silver,
        doc_md          = "BronzeToSilverAgent: validate + clean → Silver (local + MinIO)",
    )

    t3_silver_to_gold = PythonOperator(
        task_id         = "t3_silver_to_gold",
        python_callable = task_silver_to_gold,
        doc_md          = "SilverToGoldAgent: aggregate KPIs + top-N → Gold (local + MinIO)",
    )

    t4_verify_gold = PythonOperator(
        task_id         = "t4_verify_gold",
        python_callable = task_verify_gold,
        doc_md          = "Verify gold/latest.json is well-formed in MinIO (or local fallback)",
    )

    t5_load_postgres = PythonOperator(
        task_id         = "t5_load_postgres",
        python_callable = task_load_postgres,
        doc_md          = "Bulk-load Silver rows + Gold KPI summary into PostgreSQL (parallel with t4)",
    )

    # ── Task dependencies ─────────────────────────────────────────────────────
    # t1 → t2 → t3 → t4 (verify)   parallel fan-out after Gold step
    #                  └→ t5 (postgres)
    t1_extract >> t2_bronze_to_silver >> t3_silver_to_gold >> [t4_verify_gold, t5_load_postgres]

