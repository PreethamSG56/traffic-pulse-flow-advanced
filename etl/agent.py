"""
etl/agent.py  ─  Transfer Agents
────────────────────────────────────────────────────────────────────────────────
Defines two agent classes that own the logic of moving data between buckets:

  BronzeToSilverAgent  ─  reads from Bronze, writes to Silver (local + MinIO)
  SilverToGoldAgent    ─  reads from Silver, writes to Gold   (local + MinIO)

Each agent is stateful (tracks last run, file counts) and exposes:
  agent.run(input_path)  → output_path
  agent.status()         → dict with timing + metrics

run_full_pipeline()  chains both agents end-to-end and is the
single entry point used by the Airflow DAG and for standalone testing.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

from etl.extract   import extract_raw_traffic
from etl.transform import transform_bronze_to_silver
from etl.aggregate import aggregate_silver_to_gold

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s  %(message)s",
)


# ─────────────────────────────────────────────────────────────────────────────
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

    def run(self, bronze_path: str) -> str:
        """
        Transfer one Bronze file to Silver.

        Parameters
        ----------
        bronze_path : str
            Path to the JSON file in the Bronze bucket.

        Returns
        -------
        str
            Path to the Silver CSV produced.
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

    def status(self) -> dict:
        return {
            "agent":      self.name,
            "total_runs": self._runs,
            "last_run":   self._last_run,
            "last_input": self._last_input,
            "last_output":self._last_output,
            "duration_s": self._last_duration_s,
        }


# ─────────────────────────────────────────────────────────────────────────────
class SilverToGoldAgent:
    """
    Agent responsible for transferring data from the Silver bucket to Gold,
    computing all KPIs and aggregations in transit.
    """

    name = "SilverToGoldAgent"

    def __init__(self):
        self.log                     = logging.getLogger(self.name)
        self._runs: int              = 0
        self._last_run: Optional[str]    = None
        self._last_input: Optional[str]  = None
        self._last_output: Optional[str] = None
        self._last_duration_s: Optional[float] = None

    def run(self, silver_path: str) -> str:
        """
        Transfer one Silver file to Gold.

        Parameters
        ----------
        silver_path : str
            Path to the CSV in the Silver bucket.

        Returns
        -------
        str
            Path to the Gold latest.json produced.
        """
        self.log.info("▶ Starting transfer: Silver → Gold")
        self.log.info("  Input : %s", silver_path)

        t0        = time.perf_counter()
        gold_path = aggregate_silver_to_gold(silver_path)
        elapsed   = round(time.perf_counter() - t0, 2)

        self._runs           += 1
        self._last_run        = datetime.utcnow().isoformat()
        self._last_input      = silver_path
        self._last_output     = gold_path
        self._last_duration_s = elapsed

        self.log.info("✔ Silver → Gold complete in %.2fs", elapsed)
        self.log.info("  Output: %s", gold_path)
        return gold_path

    def status(self) -> dict:
        return {
            "agent":      self.name,
            "total_runs": self._runs,
            "last_run":   self._last_run,
            "last_input": self._last_input,
            "last_output":self._last_output,
            "duration_s": self._last_duration_s,
        }


# ─────────────────────────────────────────────────────────────────────────────
def run_full_pipeline() -> dict:
    """
    Run the complete ETL pipeline end-to-end:

        [API] → Bronze (local + MinIO)
             → BronzeToSilverAgent → Silver (local + MinIO)
             → SilverToGoldAgent   → Gold   (local + MinIO)

    Returns
    -------
    dict
        Paths to all produced files and agent status summaries.
    """
    log = logging.getLogger("Pipeline")
    log.info("=" * 60)
    log.info("  Karnataka Traffic ETL Pipeline  —  %s", datetime.utcnow().isoformat())
    log.info("=" * 60)

    # ── Report storage backend ─────────────────────────────────────────────────
    try:
        from minio_config import STORAGE_BACKEND, MINIO_ENDPOINT
        if STORAGE_BACKEND == "minio":
            log.info("  Storage: MinIO @ %s", MINIO_ENDPOINT)
        else:
            log.info("  Storage: Local filesystem only")
    except Exception:
        pass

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
    log.info("=" * 60)
    log.info("  Pipeline complete in %.2f s", total_elapsed)
    log.info("  Bronze : %s", bronze_path)
    log.info("  Silver : %s", silver_path)
    log.info("  Gold   : %s", gold_path)
    log.info("=" * 60)

    return {
        "bronze_path":      bronze_path,
        "silver_path":      silver_path,
        "gold_path":        gold_path,
        "total_duration_s": total_elapsed,
        "b2s_agent":        b2s_agent.status(),
        "s2g_agent":        s2g_agent.status(),
    }


if __name__ == "__main__":
    result = run_full_pipeline()
    print("\n--- Pipeline Result ---")
    for k, v in result.items():
        if isinstance(v, dict):
            print(f"  {k}:")
            for kk, vv in v.items():
                print(f"    {kk}: {vv}")
        else:
            print(f"  {k}: {v}")
