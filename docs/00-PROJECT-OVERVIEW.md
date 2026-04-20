# 🚦 Karnataka Traffic Intelligence Pipeline - Complete Guide

## Table of Contents

This documentation provides a comprehensive, line-by-line explanation of the entire Karnataka Traffic Intelligence Pipeline project.

### Documentation Structure

1. **[00-PROJECT-OVERVIEW.md](00-PROJECT-OVERVIEW.md)** *(You are here)*
   - Project introduction
   - Architecture overview
   - Data flow diagram
   - Technology stack

2. **[01-DOCKER-INFRASTRUCTURE.md](01-DOCKER-INFRASTRUCTURE.md)**
   - Docker setup and configuration
   - Understanding docker-compose.yml
   - Container orchestration
   - MinIO and PostgreSQL services

3. **[02-CONFIGURATION.md](02-CONFIGURATION.md)**
   - Configuration management (minio_config.py)
   - Environment variables
   - MinIO/S3 setup
   - Storage backend selection

4. **[03-DAG-ORCHESTRATION.md](03-DAG-ORCHESTRATION.md)**
   - Apache Airflow DAG structure
   - Task dependencies
   - Execution flow
   - Task scheduling (every 5 minutes)

5. **[04-DATA-EXTRACTION.md](04-DATA-EXTRACTION.md)**
   - TomTom Traffic API integration (extract.py)
   - NYC Open Data API fallback
   - Sample data fallback
   - Bronze layer storage

6. **[05-DATA-TRANSFORMATION.md](05-DATA-TRANSFORMATION.md)**
   - Bronze → Silver transformation (transform.py)
   - Schema validation and cleaning
   - City detection and congestion scoring
   - Vectorized operations with NumPy

7. **[06-DATA-AGGREGATION.md](06-DATA-AGGREGATION.md)**
   - Silver → Gold aggregation (aggregate.py)
   - KPI computation
   - Network-level and city-level stats
   - Gold JSON structure

8. **[07-TRANSFER-AGENTS.md](07-TRANSFER-AGENTS.md)**
   - BronzeToSilverAgent (agent.py)
   - SilverToGoldAgent
   - run_full_pipeline() entry point
   - Agent status tracking

9. **[08-DATA-LOADING.md](08-DATA-LOADING.md)**
   - PostgreSQL integration (postgres_loader.py)
   - Silver table schema
   - Gold summary table
   - Bulk UPSERT operations

10. **[09-DASHBOARD.md](09-DASHBOARD.md)**
    - Dash/Plotly dashboard (app.py)
    - KPI cards and charts
    - 4 tabs: Overview · Segments · Trends · Pipeline
    - Real-time callbacks

11. **[10-COMPLETE-WORKFLOW.md](10-COMPLETE-WORKFLOW.md)**
    - End-to-end execution flow
    - Data layer transitions
    - Error handling
    - Quick-start guide

---

## 🎯 Project Overview

### What Does This Project Do?

The **Karnataka Traffic Intelligence Pipeline** is a fully automated data engineering system that:

1. **Extracts** real-time traffic segment data from TomTom / NYC Open Data APIs
2. **Transforms** and cleans the data using vectorized pandas operations
3. **Aggregates** KPIs (speeds, congestion scores, city stats) into a Gold JSON
4. **Loads** data into PostgreSQL for analytics and historical tracking
5. **Visualises** insights through an interactive Plotly Dash dashboard

### Real-World Use Case

This pipeline answers questions like:
- What is the current congestion level across Karnataka road corridors?
- Which cities (Bengaluru, Mysuru, Hubballi…) are experiencing heavy traffic right now?
- How has the network speed trend changed over the last 24 hours?
- Which specific road segments are the slowest or fastest?

---

## 🏗️ Architecture Overview

### System Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    ORCHESTRATION LAYER                       │
│                   Apache Airflow DAG                         │
│  (traffic_etl_pipeline — runs every 5 minutes)               │
└─────────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                             │
│  ┌───────────────┐  ┌────────────────┐  ┌───────────────┐  │
│  │  TomTom API   │  │ NYC Open Data  │  │ Sample Data   │  │
│  │  (Real-time)  │  │ (Free fallback)│  │ (Offline)     │  │
│  └───────────────┘  └────────────────┘  └───────────────┘  │
└─────────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────────┐
│                    DATA LAKE (MinIO S3)                      │
│  ┌──────────────┐ → ┌──────────────┐ → ┌──────────────┐    │
│  │   BRONZE     │   │    SILVER    │   │     GOLD     │    │
│  │  Raw JSON    │   │  Cleaned CSV │   │  KPI JSON    │    │
│  └──────────────┘   └──────────────┘   └──────────────┘    │
└─────────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────────┐
│                  STORAGE & ANALYTICS                         │
│  ┌──────────────────┐       ┌──────────────────┐           │
│  │   PostgreSQL     │  →    │  Plotly Dash     │           │
│  │   (traffic_db)   │       │  (Dashboard)     │           │
│  │                  │       │  localhost:8050   │           │
│  └──────────────────┘       └──────────────────┘           │
└─────────────────────────────────────────────────────────────┘
```

---

## 📊 Data Flow: Bronze → Silver → Gold

### Medallion Architecture

This project implements the **Medallion Architecture** (3-layer variant):

#### 1. **Bronze Layer** (Raw Data)
- **What**: Unprocessed JSON directly from the API
- **Format**: JSON files stored locally and in MinIO S3
- **Content**:
  - `link_id`, `link_name`, `speed`, `travel_time`, `data_as_of`
  - Metadata: source, ingested_at, record_count
- **Location**: `buckets/bronze/` and MinIO `traffic-bronze` bucket
- **Example File**: `traffic_20260416_143000.json`

#### 2. **Silver Layer** (Cleaned Data)
- **What**: Cleaned, validated, and enriched CSV
- **Format**: CSV files processed by pandas + NumPy
- **Content**:
  - All Bronze fields plus:
  - `city` (extracted from link_name)
  - `congestion_level` (Free Flow / Moderate / Heavy / Gridlock)
  - `congestion_score` (0–100)
  - `processed_at`, `data_source`
- **Location**: `buckets/silver/` and MinIO `traffic-silver` bucket
- **Example File**: `traffic_20260416_143000.csv`

#### 3. **Gold Layer** (Aggregated KPIs)
- **What**: Fully aggregated, dashboard-ready JSON
- **Format**: Structured JSON with multiple sections
- **Content**:
  - `_meta`: Timestamps and source info
  - `summary`: Network-level KPIs (avg speed, congestion score, percentages)
  - `congestion_distribution`: Count per level
  - `city_stats`: Per-city aggregations
  - `top_segments`: Top 10 slowest and fastest corridors
  - `all_segments`: Full segment list
  - `speed_histogram`: Histogram data for chart
- **Location**: `buckets/gold/latest.json` + `archive/` and MinIO `traffic-gold`
- **Example File**: `buckets/gold/latest.json`

---

## 🛠️ Technology Stack

### Core Technologies

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Orchestration** | Apache Airflow 2.x | Workflow scheduling every 5 min |
| **Extraction** | TomTom API / NYC Open Data | Real-time traffic feed |
| **Transformation** | pandas + NumPy | Vectorized data cleaning |
| **Storage** | MinIO (S3-compatible) | Object storage (Data Lake) |
| **Database** | PostgreSQL 16 | Relational DB for analytics |
| **Dashboard** | Plotly Dash + Bootstrap | Interactive real-time UI |
| **Containerisation** | Docker & Docker Compose | Infrastructure management |

### Python Libraries

| Library | Purpose |
|---------|---------|
| `pandas` | DataFrame manipulation |
| `numpy` | Vectorized operations |
| `requests` | API calls |
| `boto3` | S3/MinIO interaction |
| `psycopg2-binary` | PostgreSQL adapter |
| `dash` | Web dashboard framework |
| `plotly` | Interactive charts |
| `dash-bootstrap-components` | UI styling (CYBORG theme) |

---

## 🔄 Complete Workflow Overview

### Step-by-Step Process

1. **Airflow Scheduler** triggers the DAG every 5 minutes
2. **Task 1**: `t1_extract` calls TomTom → NYC Open Data → Sample, saves Bronze JSON
3. **Task 2**: `t2_bronze_to_silver` — BronzeToSilverAgent cleans and enriches → Silver CSV
4. **Task 3**: `t3_silver_to_gold` — SilverToGoldAgent computes KPIs → Gold JSON
5. **Task 4**: `t4_verify_gold` — sanity-checks Gold file structure *(parallel with Task 5)*
6. **Task 5**: `t5_load_postgres` — bulk-UPSERTs Silver rows + Gold summary into PostgreSQL *(parallel with Task 4)*

### Task Dependencies

```
t1_extract
     ↓
t2_bronze_to_silver
     ↓
t3_silver_to_gold
          ├→ t4_verify_gold
          └→ t5_load_postgres
```

---

## 📦 Container Architecture

### Docker Services

| Service | Container | Port | Purpose |
|---------|-----------|------|---------|
| MinIO | `traffic_minio` | 9000, 9001 | Object storage (Data Lake) |
| MinIO Init | `traffic_mc_init` | — | Creates medallion buckets (one-shot) |
| PostgreSQL | `traffic_postgres` | 5432 | Silver rows + Gold KPI DB |

---

## 🎓 How to Use This Documentation

### Reading Order

If you're new to the project:
1. Start with **01-DOCKER-INFRASTRUCTURE** to understand the foundation
2. Move to **02-CONFIGURATION** to understand settings
3. Read **03-DAG-ORCHESTRATION** to understand the workflow
4. Follow **04 → 08** to understand each ETL step
5. Read **09-DASHBOARD** to understand the Dash app
6. Finish with **10-COMPLETE-WORKFLOW** to see how everything connects

### What You'll Learn

By the end of this documentation, you'll understand:
- ✅ How Docker containers provide MinIO and PostgreSQL
- ✅ How Airflow orchestrates the 5-task pipeline
- ✅ How data flows Bronze → Silver → Gold
- ✅ How vectorized pandas/NumPy transforms large datasets efficiently
- ✅ How Transfer Agents encapsulate pipeline steps
- ✅ How the Dash dashboard reacts to live data via callbacks
- ✅ How to monitor and debug the pipeline

---

## 🚀 Quick Start (Recommended for Windows)

The easiest way to run the project is using the included `.bat` files.

```cmd
# 1. Clone the repository
git clone <repo-url>
cd traffic-flow-advanced

# 2. Configure environment
cp .env.example .env
# Edit .env: set TOMTOM_API_KEY (optional) and STORAGE_BACKEND

# 3. For a single run and dashboard launch
.\start.bat

# OR: For a continuous 60-minute loop
.\start_continuous.bat
```

> **💡 Note:** The batch scripts automatically handle configuring the virtual environment, spinning up `docker compose` for MinIO/PostgreSQL, and launching the Dash dashboard. If Docker is unavailable, the pipeline falls back to local storage automatically.

If you refer to run manually or on non-Windows environments:
```bash
docker compose up -d
python -m etl.agent
python app.py
```

---

## 📝 Next Steps

Continue to **[01-DOCKER-INFRASTRUCTURE.md](01-DOCKER-INFRASTRUCTURE.md)** to start the detailed walkthrough.

---

## 🤔 Questions Answered in This Documentation

- **Why use medallion architecture?** → Clear data lineage, allows reprocessing at any layer
- **Why MinIO instead of AWS S3?** → Local development, no cloud costs, fully S3-compatible
- **Why pandas over Spark?** → Sufficient for this scale; ~10× faster startup than Spark
- **Why Plotly Dash?** → Pure Python, reactive callbacks, no JavaScript needed
- **Why two fallback sources?** → Resilience; TomTom → NYC API → sample data chain
- **Why PostgreSQL?** → Reliable, supports bulk UPSERT, integrates with BI tools

---

**Ready to dive deep?** Let's start with the infrastructure! → [01-DOCKER-INFRASTRUCTURE.md](01-DOCKER-INFRASTRUCTURE.md)
