# 🚦 TrafficIQ: Karnataka Traffic Intelligence Platform

![Dashboard Preview](assets/dashboard.png)

A production-grade, end-to-end data engineering pipeline that extracts, transforms, and visualizes real-time traffic data across the road network of Karnataka, India. 

The **TrafficIQ** platform uses an automated Medallion architecture (Bronze ➔ Silver ➔ Gold) to continuously monitor road corridors, compute network congestion scores, aggregate city-level statistics, and store historical trends—all visualized through an interactive Plotly Dash dashboard.

## ✨ Key Features
- **Medallion Data Architecture**: Raw JSON extracts (Bronze), vectorized cleaned CSV data (Silver), and aggregated KPI JSONs (Gold).
- **Automated ETL Pipeline**: Fully encapsulated, automated transfer agents handling data state transitions.
- **Real-Time Dashboard**: An interactive, dark-themed (Cyborg) Plotly Dash GUI with live-updating KPIs.
- **Dockerized Infrastructure**: Runs seamlessly with MinIO (S3 compatible data lake) and PostgreSQL 16.
- **Fail-Safe Fallbacks**: Automatically degrades to local storage and sample data if Docker containers or APIs are unreachable.
- **Dual Execution Modes**: Robust Apache Airflow DAGs for production or simple `.bat` scripts for local development on Windows.

---

## 🏗️ Architecture Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Orchestration** | Python / `.bat` Scripts / Airflow | Workflow scheduling & execution |
| **Extraction** | TomTom API / NYC Open Data | Real-time traffic segment feed |
| **Transformation** | Pandas + NumPy | High-performance vectorized data cleaning |
| **Storage (Data Lake)**| MinIO | S3-compatible object storage |
| **Database** | PostgreSQL 16 | Relational DB for aggregation and analytics |
| **Dashboard** | Plotly Dash + Bootstrap | Interactive UI and real-time visualization |

---

## 🚀 Quick Start (Windows)

This project is optimized for ease-of-use on Windows environments.

### 1. Prerequisites
- **Git**
- **Python 3.9+**
- **Docker Desktop** (optional, but recommended for MinIO and Postgres)

### 2. Setup Environment
```bash
git clone https://github.com/preethamsg56/traffic-flow-advanced.git
cd traffic-flow-advanced

# Create a virtual environment and install dependencies
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt

# Configure settings
cp .env.example .env
# Edit .env to add your TOMTOM_API_KEY if you have one.
```

### 3. Run the Platform

**For a single run and dashboard launch:**
```cmd
.\start.bat
```
*What this does: Activates the environment, spins up Docker services (`docker compose up -d`), creates the database schema, runs the ETL pipeline once, and hosts the dashboard on `http://localhost:8050`.*

**For continuous tracking (Hourly ETL):**
```cmd
.\start_continuous.bat
```
*What this does: Runs the pipeline in a continuous loop every 60 minutes and launches the dashboard in the background.*

> **💡 Note on Docker:** If Docker is not running, the platform is smart enough to detect it and will gracefully fall back to storing all data locally in the `buckets/` folder!

---

## 📚 Comprehensive Documentation

Dive into the details of how the pipeline operates! We've provided an extensive line-by-line guide:

1. [**Project Overview**](docs/00-PROJECT-OVERVIEW.md) - Deep dive into architecture and data flow.
2. [**Docker Infrastructure**](docs/01-DOCKER-INFRASTRUCTURE.md) - Container setup and config.
3. [**Configuration**](docs/02-CONFIGURATION.md) - Managing variables, MinIO, and Storage backends.
4. [**DAG Orchestration**](docs/03-DAG-ORCHESTRATION.md) - Airflow scheduling flow.
5. [**Complete Workflow**](docs/10-COMPLETE-WORKFLOW.md) - End-to-end execution.

*To see all documents, visit the `docs/` folder.*

---

## 🤝 Contributing
Contributions are welcome! Please ensure that your pull requests pass existing data validation checks in the transformation layer, and add your dependencies to `requirements.txt`.

## 📜 License
This project is licensed under the MIT License - see the `LICENSE` file for details.
