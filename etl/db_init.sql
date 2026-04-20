-- ─────────────────────────────────────────────────────────────────────────────
-- etl/db_init.sql  —  Karnataka Traffic Pipeline — PostgreSQL Schema
-- ─────────────────────────────────────────────────────────────────────────────
-- Run once (or on every startup; all statements are idempotent via IF NOT EXISTS)
--
--   psql -U traffic_user -d traffic_db -f etl/db_init.sql
--   OR  python -m etl.postgres_loader --init
-- ─────────────────────────────────────────────────────────────────────────────

-- ── Silver table  (one row per road segment per pipeline run) ─────────────────
CREATE TABLE IF NOT EXISTS traffic_silver (
    id                BIGSERIAL       PRIMARY KEY,
    link_id           VARCHAR(64)     NOT NULL,
    link_name         TEXT,
    speed             DOUBLE PRECISION,
    travel_time       DOUBLE PRECISION,
    city              VARCHAR(128),
    congestion_level  VARCHAR(32),
    congestion_score  SMALLINT,
    data_as_of        TIMESTAMPTZ,
    processed_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    data_source       VARCHAR(64),
    run_id            TEXT                         -- Airflow DAG run_id for traceability
);

-- Index: fast lookups by city and time range (used by dashboard queries)
CREATE INDEX IF NOT EXISTS idx_silver_city         ON traffic_silver (city);
CREATE INDEX IF NOT EXISTS idx_silver_processed_at ON traffic_silver (processed_at DESC);
CREATE INDEX IF NOT EXISTS idx_silver_link_id      ON traffic_silver (link_id);
CREATE INDEX IF NOT EXISTS idx_silver_congestion   ON traffic_silver (congestion_level);

-- ── Gold summary table  (one row per pipeline aggregation) ───────────────────
CREATE TABLE IF NOT EXISTS traffic_gold_summary (
    id                       BIGSERIAL        PRIMARY KEY,
    aggregated_at            TIMESTAMPTZ      NOT NULL UNIQUE,   -- dedup key for UPSERT
    total_segments           INT,
    avg_speed_kmh            DOUBLE PRECISION,
    median_speed_kmh         DOUBLE PRECISION,
    min_speed_kmh            DOUBLE PRECISION,
    max_speed_kmh            DOUBLE PRECISION,
    network_congestion_score DOUBLE PRECISION,
    pct_free_flow            DOUBLE PRECISION,
    pct_moderate             DOUBLE PRECISION,
    pct_heavy                DOUBLE PRECISION,
    pct_gridlock             DOUBLE PRECISION,
    data_source              VARCHAR(64),
    silver_source            TEXT
);

CREATE INDEX IF NOT EXISTS idx_gold_aggregated_at  ON traffic_gold_summary (aggregated_at DESC);
