@echo off
title Karnataka Traffic Intelligence Dashboard
color 0B

echo.
echo  ╔══════════════════════════════════════════════════════════════╗
echo  ║   Karnataka Traffic Intelligence Platform                    ║
echo  ║   ETL: Bronze → Silver → Gold  +  PostgreSQL + MinIO         ║
echo  ╚══════════════════════════════════════════════════════════════╝
echo.

:: ── 1. Activate venv ─────────────────────────────────────────────────────────
call venv\Scripts\activate.bat

:: ── 2. Ensure Docker services are up (MinIO + PostgreSQL) ────────────────────
echo  [*] Starting Docker services (MinIO + PostgreSQL)...
docker compose up -d --wait 2>nul
if %errorlevel% neq 0 (
    echo  [!] Docker not running or docker-compose failed.
    echo      MinIO  ^& PostgreSQL unavailable — pipeline will use local storage only.
) else (
    echo  [+] Docker services are up.
    echo  [+]   MinIO    : http://localhost:9000  (console: http://localhost:9001)
    echo  [+]   Postgres : localhost:5432  (db=traffic_db, user=traffic_user)
)
echo.

:: ── 3. Ensure MinIO buckets exist ────────────────────────────────────────────
echo  [*] Checking MinIO buckets...
python setup_minio.py 2>nul || echo  [!] MinIO bucket setup skipped (non-fatal)
echo.

:: ── 4. Initialise PostgreSQL schema ──────────────────────────────────────────
echo  [*] Initialising PostgreSQL schema (traffic_silver, traffic_gold_summary)...
python -m etl.postgres_loader 2>nul || echo  [!] PostgreSQL not reachable — PG sink disabled for this run
echo.

:: ── 5. Run initial ETL pipeline (Bronze → Silver → Gold → PG) ────────────────
echo  [*] Running full ETL pipeline...
python -m etl.agent
echo.

:: ── 6. Start Dash dashboard ───────────────────────────────────────────────────
echo  [*] Starting Dash dashboard on http://localhost:8050
echo  [*] Press Ctrl+C to stop.
echo.
python app.py

pause
