"""
etl/postgres_loader.py  ─  PostgreSQL Sink
────────────────────────────────────────────────────────────────────────────────
Loads cleaned Silver rows and Gold KPI summaries into PostgreSQL.

Features
--------
* Connection pooling via psycopg2.pool.ThreadedConnectionPool
* Bulk UPSERT using psycopg2.extras.execute_values  (fast; avoids row-by-row)
* Graceful no-op when Postgres is disabled / not reachable (never blocks pipeline)
* All connection settings are read from minio_config.py (single source of truth):

    POSTGRES_HOST      = localhost
    POSTGRES_PORT      = 5432
    POSTGRES_DB        = traffic_db
    POSTGRES_USER      = traffic_user
    POSTGRES_PASSWORD  = traffic_pass
    POSTGRES_ENABLED   = true | false   (auto-detected from POSTGRES_HOST)

Usage
-----
from etl.postgres_loader import get_pg_loader

loader = get_pg_loader()
if loader:
    loader.load_silver(df, run_id="manual_run")
    loader.load_gold(gold_payload)
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Optional

import pandas as pd

log = logging.getLogger(__name__)

# ── Connection settings — imported from centralised minio_config.py ──────────
try:
    from minio_config import (
        POSTGRES_HOST as PG_HOST,
        POSTGRES_PORT as PG_PORT,
        POSTGRES_DB   as PG_DB,
        POSTGRES_USER as PG_USER,
        POSTGRES_PASSWORD as PG_PASSWORD,
        POSTGRES_ENABLED  as PG_ENABLED,
    )
except ImportError:
    # Fallback: read directly from environment (e.g. when running in isolation)
    import os as _os
    PG_HOST     = _os.getenv("POSTGRES_HOST",     "localhost")
    PG_PORT     = int(_os.getenv("POSTGRES_PORT", "5432"))
    PG_DB       = _os.getenv("POSTGRES_DB",       "traffic_db")
    PG_USER     = _os.getenv("POSTGRES_USER",     "traffic_user")
    PG_PASSWORD = _os.getenv("POSTGRES_PASSWORD", "traffic_pass")
    _pg_env     = _os.getenv("POSTGRES_ENABLED",  "").lower()
    PG_ENABLED  = (_pg_env == "true" if _pg_env in ("true", "false")
                   else bool(_os.getenv("POSTGRES_HOST")))

# ── DDL path ──────────────────────────────────────────────────────────────────
_DDL_FILE = Path(__file__).resolve().parent / "db_init.sql"

# ── Pool settings ─────────────────────────────────────────────────────────────
_MIN_CONNS = 1
_MAX_CONNS = 4


# ─────────────────────────────────────────────────────────────────────────────
class PostgresLoader:
    """
    Thread-safe PostgreSQL loader backed by a connection pool.

    Methods
    -------
    init_schema()
        Create tables and indexes (idempotent).
    load_silver(df, run_id)
        Bulk-insert Silver DataFrame rows into traffic_silver.
    load_gold(gold_payload)
        Upsert Gold summary KPIs into traffic_gold_summary.
    close()
        Return all pool connections.
    """

    def __init__(self):
        import psycopg2
        import psycopg2.pool as pgpool

        self._pool = pgpool.ThreadedConnectionPool(
            minconn  = _MIN_CONNS,
            maxconn  = _MAX_CONNS,
            host     = PG_HOST,
            port     = PG_PORT,
            dbname   = PG_DB,
            user     = PG_USER,
            password = PG_PASSWORD,
            options  = "-c statement_timeout=30000",   # 30 s hard limit per query
            connect_timeout = 5,
        )
        log.info(
            "PostgresLoader: pool ready → %s@%s:%s/%s (min=%d max=%d)",
            PG_USER, PG_HOST, PG_PORT, PG_DB, _MIN_CONNS, _MAX_CONNS,
        )

    # ── Internals ─────────────────────────────────────────────────────────────
    def _conn(self):
        """Acquire a connection from the pool (context manager aware)."""
        return _PooledConn(self._pool)

    # ── Public API ────────────────────────────────────────────────────────────
    def init_schema(self) -> None:
        """Run db_init.sql to create tables and indexes (idempotent)."""
        ddl = _DDL_FILE.read_text(encoding="utf-8")
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(ddl)
            conn.commit()
        log.info("PostgresLoader: schema initialised from %s", _DDL_FILE.name)

    def load_silver(self, df: pd.DataFrame, run_id: str = "") -> int:
        """
        Bulk-insert cleaned Silver rows into traffic_silver.

        Skips duplicate logic intentionally — each pipeline run produces a
        fresh timestamp, so rows are always new. Historical rows accumulate
        (useful for trend queries on the dashboard).

        Parameters
        ----------
        df     : Silver DataFrame (columns from transform.py)
        run_id : Airflow DAG run_id string (optional, for traceability)

        Returns
        -------
        int
            Number of rows inserted.
        """
        from psycopg2.extras import execute_values

        cols = [
            "link_id", "link_name", "speed", "travel_time",
            "city", "congestion_level", "congestion_score",
            "data_as_of", "processed_at", "data_source", "run_id",
        ]

        # Build list of tuples — only include columns that exist in df
        records = []
        for row in df.itertuples(index=False):
            def _get(col):
                val = getattr(row, col, None)
                if val is None or (isinstance(val, float) and __import__("math").isnan(val)):
                    return None
                return val

            records.append((
                _get("link_id"),
                _get("link_name"),
                _get("speed"),
                _get("travel_time"),
                _get("city"),
                _get("congestion_level"),
                _get("congestion_score"),
                _get("data_as_of"),
                _get("processed_at"),
                _get("data_source"),
                run_id or None,
            ))

        if not records:
            log.warning("PostgresLoader.load_silver: empty DataFrame — nothing to insert.")
            return 0

        sql = f"""
            INSERT INTO traffic_silver
                ({', '.join(cols)})
            VALUES %s
        """

        with self._conn() as conn:
            with conn.cursor() as cur:
                execute_values(cur, sql, records, page_size=500)
                count = cur.rowcount
            conn.commit()

        log.info("PostgresLoader: inserted %d rows → traffic_silver (run_id=%s)", len(records), run_id)
        return len(records)

    def load_gold(self, gold_payload: dict) -> None:
        """
        Upsert the latest Gold KPI summary into traffic_gold_summary.
        Uses ON CONFLICT (aggregated_at) DO UPDATE so re-running doesn't
        create duplicate rows for the same timestamp.

        Parameters
        ----------
        gold_payload : dict as produced by aggregate.py
        """
        from psycopg2.extras import execute_values

        meta    = gold_payload.get("_meta", {})
        summary = gold_payload.get("summary", {})

        row = (
            meta.get("aggregated_at"),
            summary.get("total_segments"),
            summary.get("avg_speed_kmh"),
            summary.get("median_speed_kmh"),
            summary.get("min_speed_kmh"),
            summary.get("max_speed_kmh"),
            summary.get("network_congestion_score"),
            summary.get("pct_free_flow"),
            summary.get("pct_moderate"),
            summary.get("pct_heavy"),
            summary.get("pct_gridlock"),
            meta.get("data_source"),
            meta.get("silver_source"),
        )

        sql = """
            INSERT INTO traffic_gold_summary (
                aggregated_at, total_segments,
                avg_speed_kmh, median_speed_kmh, min_speed_kmh, max_speed_kmh,
                network_congestion_score,
                pct_free_flow, pct_moderate, pct_heavy, pct_gridlock,
                data_source, silver_source
            ) VALUES %s
            ON CONFLICT (aggregated_at) DO UPDATE SET
                total_segments           = EXCLUDED.total_segments,
                avg_speed_kmh            = EXCLUDED.avg_speed_kmh,
                median_speed_kmh         = EXCLUDED.median_speed_kmh,
                min_speed_kmh            = EXCLUDED.min_speed_kmh,
                max_speed_kmh            = EXCLUDED.max_speed_kmh,
                network_congestion_score = EXCLUDED.network_congestion_score,
                pct_free_flow            = EXCLUDED.pct_free_flow,
                pct_moderate             = EXCLUDED.pct_moderate,
                pct_heavy                = EXCLUDED.pct_heavy,
                pct_gridlock             = EXCLUDED.pct_gridlock,
                data_source              = EXCLUDED.data_source,
                silver_source            = EXCLUDED.silver_source
        """

        with self._conn() as conn:
            with conn.cursor() as cur:
                execute_values(cur, sql, [row])
            conn.commit()

        log.info(
            "PostgresLoader: upserted Gold summary → traffic_gold_summary "
            "(aggregated_at=%s, segments=%s)",
            row[0], row[1],
        )

    def close(self) -> None:
        """Close all pool connections."""
        try:
            self._pool.closeall()
            log.info("PostgresLoader: pool closed.")
        except Exception:
            pass


# ─────────────────────────────────────────────────────────────────────────────
class _PooledConn:
    """Context manager that acquires / releases a pooled connection."""

    def __init__(self, pool):
        self._pool = pool
        self._conn = None

    def __enter__(self):
        self._conn = self._pool.getconn()
        return self._conn

    def __exit__(self, exc_type, exc, tb):
        if exc_type:
            try:
                self._conn.rollback()
            except Exception:
                pass
        self._pool.putconn(self._conn)


# ─────────────────────────────────────────────────────────────────────────────
# Singleton factory
# ─────────────────────────────────────────────────────────────────────────────
_pg_loader: Optional[PostgresLoader] = None


def get_pg_loader() -> Optional[PostgresLoader]:
    """
    Return the shared PostgresLoader instance, or None if Postgres is
    disabled or unreachable.  Always safe to call — never raises.
    """
    global _pg_loader
    if _pg_loader is not None:
        return _pg_loader

    if not PG_ENABLED:
        log.info("PostgresLoader: disabled (POSTGRES_HOST not set / POSTGRES_ENABLED=false).")
        return None

    try:
        _pg_loader = PostgresLoader()
        _pg_loader.init_schema()
        return _pg_loader
    except Exception as exc:
        log.warning("PostgresLoader: unavailable, skipping PG sink. Reason: %s", exc)
        return None


# ─────────────────────────────────────────────────────────────────────────────
# CLI  —  python -m etl.postgres_loader --init
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [PG] %(message)s")
    loader = get_pg_loader()
    if loader:
        print("✅ Connected to PostgreSQL and schema is ready.")
        print(f"   Host : {PG_HOST}:{PG_PORT}")
        print(f"   DB   : {PG_DB}")
        print(f"   User : {PG_USER}")
    else:
        print("⚠️  PostgreSQL not enabled or not reachable.")
        print("   Set POSTGRES_HOST in .env to enable the PG sink.")
        sys.exit(0)
