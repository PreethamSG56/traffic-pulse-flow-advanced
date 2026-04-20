@echo off
title Karnataka Traffic — Continuous Pipeline + Dashboard
color 0A

echo.
echo  ╔══════════════════════════════════════════════════════╗
echo  ║   Karnataka Traffic  —  Continuous Pipeline Mode     ║
echo  ║   ETL runs every 60 min  /  Dashboard on :8050       ║
echo  ╚══════════════════════════════════════════════════════╝
echo.

call venv\Scripts\activate.bat

:: ── MinIO check ───────────────────────────────────────────────────────────
echo  [*] Checking MinIO…
python setup_minio.py 2>nul || echo  [!] MinIO unavailable — running in local mode
echo.

:: ── Initial pipeline run ──────────────────────────────────────────────────
echo  [*] Running initial ETL pipeline…
python -m etl.agent
echo.

:: ── Start Dash in background window ──────────────────────────────────────
echo  [*] Starting Dash dashboard (http://localhost:8050)…
start "TrafficIQ Dashboard" cmd /k "call venv\Scripts\activate.bat && python app.py"
timeout /t 3 /nobreak >nul

:: ── Continuous ETL loop (hourly) ──────────────────────────────────────────
echo  [*] Continuous ETL loop started (Ctrl+C to stop)
:loop
timeout /t 3600 /nobreak >nul
echo  [%time%] Running scheduled ETL pipeline…
python -m etl.agent
goto loop
