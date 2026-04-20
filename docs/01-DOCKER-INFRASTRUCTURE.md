# 🐳 Docker Infrastructure - Complete Breakdown

## Table of Contents
- [Overview](#overview)
- [Docker Compose Analysis](#docker-compose-analysis)
- [MinIO Service](#minio-service)
- [Bucket Initialiser (mc-init)](#bucket-initialiser-mc-init)
- [PostgreSQL Service](#postgresql-service)
- [Volumes and Persistence](#volumes-and-persistence)
- [Troubleshooting](#troubleshooting)

---

## Overview

**Location**: `/docker-compose.yml`

The pipeline's supporting infrastructure runs inside Docker containers. This approach provides:
- **Isolation**: Each service runs independently
- **Reproducibility**: Same environment everywhere
- **Portability**: Runs on any machine with Docker
- **Persistence**: Data survives container restarts via named volumes

> **Note**: Unlike the heavy Wikipedia project (Airflow + Spark + Metabase), this project keeps Docker minimal. The Python ETL code and Dash dashboard run **outside** Docker on your local machine. Docker only provides MinIO (object storage) and PostgreSQL (relational DB).

---

## Docker Compose Analysis

**Location**: `/docker-compose.yml`

### Version and Top-Level

```yaml
version: "3.9"
```

**What it does**:
- Specifies Docker Compose file format version
- Version 3.9 supports all modern Docker Compose features including health checks, `depends_on` conditions, and named volumes

---

## MinIO Service

```yaml
services:
  minio:
    image: quay.io/minio/minio:latest
    container_name: traffic_minio
    restart: unless-stopped
```

**What it does**:
- `image: quay.io/minio/minio:latest`: Official MinIO image from Quay.io registry
- `container_name: traffic_minio`: Fixed name (avoids random Docker names)
- `restart: unless-stopped`: Auto-restarts if it crashes, but not if you manually stopped it

---

```yaml
    ports:
      - "9000:9000"    # S3 / SDK API
      - "9001:9001"    # Web console
```

**What it does**:
- **Port mapping**: `HOST:CONTAINER`
- Port `9000`: S3-compatible API — your Python code (`boto3`) talks here
- Port `9001`: MinIO web console — open `http://localhost:9001` in a browser

---

```yaml
    environment:
      MINIO_ROOT_USER:     minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
```

**What it does**:
- Sets admin credentials for the MinIO instance
- Both username and password are `minioadmin`
- Used when logging into the web console and when the Python `boto3` client authenticates

**Security note**: These are development defaults — change in production.

---

```yaml
    command: server /data --console-address ":9001"
```

**What it does**:
- `server /data`: Starts MinIO server using `/data` directory inside the container as its storage root
- `--console-address ":9001"`: Tells MinIO to host the web UI on port 9001 (separate from API port 9000)

---

```yaml
    volumes:
      - minio_data:/data
```

**What it does**:
- **Named volume mount**: Syncs Docker-managed storage to container's `/data`
- `minio_data`: Volume name (defined at bottom of file)
- All uploaded files (buckets, objects) live here and persist across restarts

**What's stored?**
```
minio_data volume:
└── data/
    ├── traffic-bronze/      ← Raw JSON files
    ├── traffic-silver/      ← Cleaned CSV files
    └── traffic-gold/
        ├── latest.json      ← Dashboard reads this
        └── archive/         ← Historical snapshots
```

---

```yaml
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 15s
      timeout: 5s
      retries: 5
```

**What it does**:
- Periodically checks if MinIO is alive
- `curl -f`: Fails on non-2xx HTTP responses
- `interval: 15s`: Check every 15 seconds
- `retries: 5`: Mark as unhealthy after 5 failures
- **Critical for `mc-init`**: The initialiser service waits for this check to pass before creating buckets

---

## Bucket Initialiser (mc-init)

```yaml
  mc-init:
    image: quay.io/minio/mc:latest
    container_name: traffic_mc_init
    depends_on:
      minio:
        condition: service_healthy
```

**What it does**:
- `image: quay.io/minio/mc:latest`: MinIO Client (`mc`) — command-line tool for managing MinIO
- `container_name: traffic_mc_init`: Fixed name
- `depends_on: minio: condition: service_healthy`: Waits for MinIO to pass its health check before starting
  - Prevents "connection refused" errors during bucket creation

---

```yaml
    entrypoint: >
      /bin/sh -c "
        mc alias set local http://minio:9000 minioadmin minioadmin &&
        mc mb --ignore-existing local/traffic-bronze &&
        mc mb --ignore-existing local/traffic-silver &&
        mc mb --ignore-existing local/traffic-gold   &&
        echo 'Buckets ready: traffic-bronze  traffic-silver  traffic-gold'
      "
```

**What it does** (line by line):

```sh
mc alias set local http://minio:9000 minioadmin minioadmin
```
- Creates a MinIO alias called `local` pointing to the MinIO server
- `http://minio:9000`: Uses Docker's internal DNS — `minio` resolves to the MinIO container's IP

```sh
mc mb --ignore-existing local/traffic-bronze
mc mb --ignore-existing local/traffic-silver
mc mb --ignore-existing local/traffic-gold
```
- `mb`: `make bucket`
- `--ignore-existing`: Idempotent — no error if bucket already exists
- Creates the three medallion buckets if they don't exist

**One-shot behaviour**:
- This container runs its commands and **exits** — it is not a long-running service
- Docker Compose still tracks it, but it doesn't restart (no `restart` policy)

---

## PostgreSQL Service

```yaml
  postgres:
    image: postgres:16-alpine
    container_name: traffic_postgres
    restart: unless-stopped
```

**What it does**:
- `postgres:16-alpine`: PostgreSQL 16 on Alpine Linux (minimal ~50MB image)
- `container_name: traffic_postgres`: Fixed name
- `restart: unless-stopped`: Auto-restarts on crash

---

```yaml
    ports:
      - "5432:5432"
```

**What it does**:
- Maps container's PostgreSQL port to host port `5432`
- Allows external tools (DBeaver, pgAdmin, etc.) to connect via `localhost:5432`

---

```yaml
    environment:
      POSTGRES_DB:       traffic_db
      POSTGRES_USER:     traffic_user
      POSTGRES_PASSWORD: traffic_pass
```

**What it does**:
- Creates a database `traffic_db` on first startup
- Creates a user `traffic_user` with password `traffic_pass`
- The Python ETL code connects with these credentials

**Connection string**:
```python
psycopg2.connect(
    host="localhost",
    port=5432,
    database="traffic_db",
    user="traffic_user",
    password="traffic_pass"
)
```

---

```yaml
    volumes:
      - pgdata:/var/lib/postgresql/data
```

**What it does**:
- Persists PostgreSQL database files to `pgdata` named volume
- Survives container restarts and `docker compose down` (but NOT `docker compose down -v`)

**What's stored?**
- `traffic_silver` table: Cleaned segment rows from every ETL run
- `traffic_gold_summary` table: Network-level KPI snapshots per run

---

```yaml
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U traffic_user -d traffic_db"]
      interval: 10s
      timeout: 5s
      retries: 5
```

**What it does**:
- `pg_isready`: PostgreSQL utility that checks if the database is ready to accept connections
- `-U traffic_user -d traffic_db`: Test with specific user and database
- Marks service healthy when the database is accepting connections

---

## Volumes and Persistence

```yaml
volumes:
  minio_data:
    driver: local
  pgdata:
    driver: local
```

**What it does**:
- Declares two named volumes managed by Docker
- `driver: local`: Data stored on the host machine inside Docker's volume directory

**Volume locations** (approximate):
- Windows (Docker Desktop): Inside the Docker VM's filesystem
- Linux: `/var/lib/docker/volumes/traffic-flow-advanced_minio_data/_data/`

**Volume contents**:
| Volume | Contents | Size |
|--------|----------|------|
| `minio_data` | Bronze JSON, Silver CSV, Gold JSON | Grows with each run |
| `pgdata` | PostgreSQL database files | ~10–100MB |

---

## Starting the Infrastructure

```bash
# Start all services (background)
docker compose up -d

# Check service status
docker compose ps

# View MinIO container logs
docker compose logs minio

# View PostgreSQL logs
docker compose logs postgres

# Stop all services (data preserved)
docker compose down

# Stop and remove ALL data (destructive!)
docker compose down -v
```

---

## Accessing Services

| Service | URL / Address | Credentials |
|---------|--------------|-------------|
| MinIO Web Console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| MinIO S3 API | http://localhost:9000 | `minioadmin` / `minioadmin` |
| PostgreSQL | `localhost:5432` | `traffic_user` / `traffic_pass` |

---

## Troubleshooting

### MinIO container won't start
```bash
# Check logs
docker compose logs minio

# Common cause: port 9000 or 9001 in use
# Solution: change port mapping in docker-compose.yml
```

### Bucket creation fails
```bash
# Check mc-init logs
docker compose logs mc-init

# Common cause: MinIO wasn't healthy yet
# Solution: Ensure healthcheck passes; increase retries if needed
```

### PostgreSQL connection refused
```bash
# Check if container is running
docker compose ps postgres

# Restart
docker compose restart postgres
```

### Out of disk space
```bash
# Remove all stopped containers and unused volumes
docker system prune --volumes
```

### Permission denied errors (Linux)
```bash
# Fix ownership
sudo chown -R $(id -u):$(id -g) ./buckets
```

---

## Next Steps

Now that you understand the infrastructure, let's explore configuration → **[02-CONFIGURATION.md](02-CONFIGURATION.md)**
