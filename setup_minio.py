"""
setup_minio.py  ─  MinIO Bucket Setup & Health Check
────────────────────────────────────────────────────────────────────────────────
Run this once after starting MinIO to create the three medallion buckets
and verify connectivity.

Usage
-----
  python setup_minio.py

Expected output
---------------
  🔌 Connecting to MinIO @ localhost:9000 …
  ✅  Connected.
  📦 Ensuring bucket: traffic-bronze … OK (already exists / created)
  📦 Ensuring bucket: traffic-silver … OK (already exists / created)
  📦 Ensuring bucket: traffic-gold   … OK (already exists / created)
  🎉  MinIO setup complete. All buckets are ready.
"""

from __future__ import annotations

import sys
from pathlib import Path

# ── Make sure project root is on the path ─────────────────────────────────────
sys.path.insert(0, str(Path(__file__).resolve().parent))


def main() -> None:
    from minio_config import (
        MINIO_ENDPOINT, ALL_BUCKETS, get_minio_client, is_minio_enabled,
    )

    if not is_minio_enabled():
        print("ℹ️  STORAGE_BACKEND=local — MinIO setup is not required.")
        return

    print(f"🔌 Connecting to MinIO @ {MINIO_ENDPOINT} …")
    try:
        client = get_minio_client()
        # A lightweight call to test the connection
        client.list_buckets()
        print("✅  Connected.\n")
    except Exception as exc:
        print(f"❌  Connection failed: {exc}")
        print("    Make sure MinIO is running:  docker compose up -d")
        sys.exit(1)

    for bucket in ALL_BUCKETS:
        print(f"📦 Ensuring bucket: {bucket:<20}", end=" … ")
        try:
            existed = client.bucket_exists(bucket)
            if not existed:
                client.make_bucket(bucket)
                print("OK (created)")
            else:
                print("OK (already exists)")
        except Exception as exc:
            print(f"FAILED — {exc}")
            sys.exit(1)

    print()
    print("🎉  MinIO setup complete. All buckets are ready.")
    print(f"    Console UI → http://{MINIO_ENDPOINT.split(':')[0]}:9001")
    print(f"    Login      → minioadmin / minioadmin")


if __name__ == "__main__":
    main()
