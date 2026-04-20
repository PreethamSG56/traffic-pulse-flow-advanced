"""
minio_config.py  ─  Centralised Configuration
────────────────────────────────────────────────────────────────────────────────
Single source of truth for all pipeline configuration:
  - MinIO / S3 object storage settings
  - Medallion bucket names (Bronze, Silver, Gold)
  - PostgreSQL connection settings
  - Storage backend selection

Environment variables (set via .env or OS environment):

  # MinIO / S3
  MINIO_ENDPOINT      Host:port for MinIO server    (default: localhost:9000)
  MINIO_ACCESS_KEY    Access key                    (default: minioadmin)
  MINIO_SECRET_KEY    Secret key                    (default: minioadmin)
  MINIO_SECURE        Use HTTPS?                    (default: false → HTTP)
  STORAGE_BACKEND     "minio" | "local"             (default: minio)

  # TomTom
  TOMTOM_API_KEY      TomTom Traffic API key        (optional)

  # PostgreSQL
  POSTGRES_HOST       DB host                       (default: localhost)
  POSTGRES_PORT       DB port                       (default: 5432)
  POSTGRES_DB         Database name                 (default: traffic_db)
  POSTGRES_USER       DB username                   (default: traffic_user)
  POSTGRES_PASSWORD   DB password                   (default: traffic_pass)
  POSTGRES_ENABLED    "true" | "false"              (auto-detected from POSTGRES_HOST)

Bucket names (fixed):
  BRONZE_BUCKET  = traffic-bronze   Raw JSON from API
  SILVER_BUCKET  = traffic-silver   Cleaned CSV
  GOLD_BUCKET    = traffic-gold     KPI JSON + archive
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

# ── Load .env if present (requires python-dotenv) ─────────────────────────────
try:
    from dotenv import load_dotenv
    _env_file = Path(__file__).resolve().parent / ".env"
    if _env_file.exists():
        load_dotenv(_env_file)
except ImportError:
    pass   # python-dotenv is optional; env vars can be set by the OS


# ── MinIO / S3 connection settings ───────────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_SECURE     = os.getenv("MINIO_SECURE",     "false").lower() == "true"

# ── Storage backend ───────────────────────────────────────────────────────────
# Set STORAGE_BACKEND=local to skip MinIO entirely (CI / no Docker)
STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "minio").lower()

# ── Medallion bucket names ────────────────────────────────────────────────────
BRONZE_BUCKET = "traffic-bronze"   # Raw JSON extracts from API
SILVER_BUCKET = "traffic-silver"   # Cleaned, validated CSV
GOLD_BUCKET   = "traffic-gold"     # Aggregated KPI JSON + archive

ALL_BUCKETS = [BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET]

# ── TomTom API ────────────────────────────────────────────────────────────────
TOMTOM_API_KEY = os.getenv("TOMTOM_API_KEY", "")

# ── PostgreSQL connection settings ────────────────────────────────────────────
POSTGRES_HOST     = os.getenv("POSTGRES_HOST",     "localhost")
POSTGRES_PORT     = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB       = os.getenv("POSTGRES_DB",       "traffic_db")
POSTGRES_USER     = os.getenv("POSTGRES_USER",     "traffic_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "traffic_pass")

# Postgres is enabled when POSTGRES_HOST is set OR POSTGRES_ENABLED=true
_pg_enabled_env = os.getenv("POSTGRES_ENABLED", "").lower()
POSTGRES_ENABLED  = (
    _pg_enabled_env == "true"
    if _pg_enabled_env in ("true", "false")
    else bool(os.getenv("POSTGRES_HOST"))
)


# ── MinIO native SDK client ───────────────────────────────────────────────────
_minio_client = None   # module-level singleton


def get_minio_client():
    """
    Return a cached MinIO SDK client instance with a fast connection timeout.
    Fails quickly (3 s) if MinIO is not reachable — does NOT hang.

    Returns
    -------
    minio.Minio | None
        Connected client, or None if STORAGE_BACKEND != 'minio'.
    """
    global _minio_client
    if STORAGE_BACKEND != "minio":
        return None
    if _minio_client is not None:
        return _minio_client
    try:
        import urllib3
        from minio import Minio

        # Short timeout so the pipeline fails fast when Docker isn't up
        http = urllib3.PoolManager(
            timeout   = urllib3.util.Timeout(connect=3, read=10),
            maxsize   = 4,
            retries   = urllib3.util.Retry(total=1, backoff_factor=0.2),
        )
        _minio_client = Minio(
            endpoint    = MINIO_ENDPOINT,
            access_key  = MINIO_ACCESS_KEY,
            secret_key  = MINIO_SECRET_KEY,
            secure      = MINIO_SECURE,
            http_client = http,
        )
        return _minio_client
    except ImportError as exc:
        raise ImportError(
            "minio package not installed. Run: pip install minio>=7.2.0"
        ) from exc


# ── boto3 / S3-compatible client ──────────────────────────────────────────────
def create_s3_client():
    """
    Create a boto3 S3 client configured to talk to MinIO.

    This is an alternative to get_minio_client() and is compatible with any
    S3-compatible object store (MinIO, AWS S3, Wasabi, etc.).

    Returns
    -------
    boto3.client
        Configured S3 client pointing at MINIO_ENDPOINT.

    Example
    -------
    s3 = create_s3_client()
    s3.put_object(Bucket=BRONZE_BUCKET, Key="file.json", Body=data)
    """
    import boto3

    # boto3 expects http:// or https:// prefix
    endpoint = MINIO_ENDPOINT
    if not endpoint.startswith(("http://", "https://")):
        protocol = "https" if MINIO_SECURE else "http"
        endpoint = f"{protocol}://{endpoint}"

    return boto3.client(
        "s3",
        endpoint_url          = endpoint,
        aws_access_key_id     = MINIO_ACCESS_KEY,
        aws_secret_access_key = MINIO_SECRET_KEY,
        region_name           = "us-east-1",   # Required by boto3; ignored by MinIO
    )


# ── Helper predicates ─────────────────────────────────────────────────────────
def is_minio_enabled() -> bool:
    """Return True if the MinIO backend is active."""
    return STORAGE_BACKEND == "minio"


def is_postgres_enabled() -> bool:
    """Return True if PostgreSQL sink is configured and enabled."""
    return POSTGRES_ENABLED


# ── Quick sanity check ────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 60)
    print("  Karnataka Traffic Pipeline — Configuration")
    print("=" * 60)
    print(f"\n  Storage backend  : {STORAGE_BACKEND.upper()}")
    print(f"  MinIO endpoint   : {MINIO_ENDPOINT}")
    print(f"  Buckets          : {', '.join(ALL_BUCKETS)}")
    print(f"\n  PostgreSQL       : {'ENABLED' if POSTGRES_ENABLED else 'DISABLED'}")
    if POSTGRES_ENABLED:
        print(f"  PG host          : {POSTGRES_HOST}:{POSTGRES_PORT}")
        print(f"  PG database      : {POSTGRES_DB}")
        print(f"  PG user          : {POSTGRES_USER}")
    print(f"\n  TomTom API key   : {'SET ✅' if TOMTOM_API_KEY else 'not set (will use NYC/sample fallback)'}")
    print()

    if is_minio_enabled():
        try:
            client = get_minio_client()
            buckets = client.list_buckets()
            print(f"  MinIO connection : ✅ Connected — {len(buckets)} bucket(s) found")
            for b in buckets:
                print(f"                     • {b.name}")
        except Exception as exc:
            print(f"  MinIO connection : ❌ Failed — {exc}")
    else:
        print("  MinIO connection : skipped (STORAGE_BACKEND=local)")
