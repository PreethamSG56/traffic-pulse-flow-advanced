"""
etl/minio_storage.py  ─  Storage Abstraction Layer
────────────────────────────────────────────────────────────────────────────────
Provides a unified interface for reading and writing ETL files, backed by
either MinIO (S3-compatible object store) or the local filesystem.

The active backend is chosen automatically from minio_config.STORAGE_BACKEND:
  "minio"  →  MinIOStorage   (default)
  "local"  →  LocalStorage   (CI / no-Docker mode)

Usage
-----
from etl.minio_storage import get_storage

storage = get_storage()

# Upload a local file to MinIO
key = storage.upload_file(local_path="/tmp/x.json", bucket="traffic-bronze")

# Download an object into memory (returns bytes)
data = storage.get_bytes(bucket="traffic-bronze", object_name="x.json")

# Download to a local path
storage.download_file(bucket="traffic-bronze", object_name="x.json",
                      dest_path="/tmp/x_copy.json")

# List objects under a prefix
names = storage.list_objects(bucket="traffic-gold", prefix="archive/")

# Check existence
exists = storage.object_exists(bucket="traffic-gold", object_name="latest.json")
"""

from __future__ import annotations

import io
import logging
import shutil
from pathlib import Path
from typing import Optional

log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
class MinIOStorage:
    """
    Object Storage backend powered by the MinIO Python SDK.
    """

    def __init__(self, client):
        self._client = client

    # ── Write ─────────────────────────────────────────────────────────────────
    def upload_file(self, local_path: str | Path, bucket: str,
                    object_name: Optional[str] = None) -> str:
        """
        Upload *local_path* to *bucket*.

        Parameters
        ----------
        local_path   : path to the local source file
        bucket       : destination MinIO bucket (must already exist)
        object_name  : key inside the bucket; defaults to the file's basename

        Returns
        -------
        str
            The MinIO object name (key).
        """
        local_path  = Path(local_path)
        object_name = object_name or local_path.name

        self._client.fput_object(
            bucket_name  = bucket,
            object_name  = object_name,
            file_path    = str(local_path),
        )
        log.info("Uploaded → minio://%s/%s", bucket, object_name)
        return object_name

    def put_bytes(self, data: bytes, bucket: str, object_name: str,
                  content_type: str = "application/octet-stream") -> str:
        """Upload raw bytes as an object."""
        self._client.put_object(
            bucket_name  = bucket,
            object_name  = object_name,
            data         = io.BytesIO(data),
            length       = len(data),
            content_type = content_type,
        )
        log.info("Uploaded bytes → minio://%s/%s (%d B)", bucket, object_name, len(data))
        return object_name

    # ── Read ──────────────────────────────────────────────────────────────────
    def get_bytes(self, bucket: str, object_name: str) -> bytes:
        """Download an object and return its raw bytes."""
        response = self._client.get_object(bucket, object_name)
        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()
        log.info("Downloaded ← minio://%s/%s (%d B)", bucket, object_name, len(data))
        return data

    def download_file(self, bucket: str, object_name: str,
                      dest_path: str | Path) -> Path:
        """Download an object to a local file."""
        dest_path = Path(dest_path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        self._client.fget_object(bucket, object_name, str(dest_path))
        log.info("Downloaded ← minio://%s/%s → %s", bucket, object_name, dest_path)
        return dest_path

    # ── Query ─────────────────────────────────────────────────────────────────
    def list_objects(self, bucket: str, prefix: str = "") -> list[str]:
        """Return a list of object names under *prefix* in *bucket*."""
        objects = self._client.list_objects(bucket, prefix=prefix, recursive=True)
        return [obj.object_name for obj in objects]

    def object_exists(self, bucket: str, object_name: str) -> bool:
        """Return True if the object exists in the bucket."""
        try:
            self._client.stat_object(bucket, object_name)
            return True
        except Exception:
            return False

    def ensure_bucket(self, bucket: str) -> None:
        """Create the bucket if it does not already exist."""
        if not self._client.bucket_exists(bucket):
            self._client.make_bucket(bucket)
            log.info("Created bucket: %s", bucket)


# ─────────────────────────────────────────────────────────────────────────────
class LocalStorage:
    """
    Filesystem-only backend — mirrors the MinIOStorage API but writes/reads
    from the local `buckets/` directory tree.  Used when STORAGE_BACKEND=local.
    """

    # Map MinIO bucket names → local folder names (strip "traffic-" prefix if present)
    _BUCKET_MAP = {
        "traffic-bronze": "bronze",
        "traffic-silver": "silver",
        "traffic-gold":   "gold",
    }

    def __init__(self, base_dir: Path):
        self._base = base_dir

    def _resolve(self, bucket: str, object_name: str) -> Path:
        local_bucket = self._BUCKET_MAP.get(bucket, bucket)
        return self._base / local_bucket / object_name

    def upload_file(self, local_path: str | Path, bucket: str,
                    object_name: Optional[str] = None) -> str:
        local_path  = Path(local_path)
        object_name = object_name or local_path.name
        dest = self._resolve(bucket, object_name)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest != local_path:
            shutil.copy2(local_path, dest)
        log.info("LocalStorage: copied → %s", dest)
        return object_name

    def put_bytes(self, data: bytes, bucket: str, object_name: str,
                  content_type: str = "application/octet-stream") -> str:
        dest = self._resolve(bucket, object_name)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        log.info("LocalStorage: wrote %d B → %s", len(data), dest)
        return object_name

    def get_bytes(self, bucket: str, object_name: str) -> bytes:
        path = self._resolve(bucket, object_name)
        data = path.read_bytes()
        log.info("LocalStorage: read %d B ← %s", len(data), path)
        return data

    def download_file(self, bucket: str, object_name: str,
                      dest_path: str | Path) -> Path:
        dest_path = Path(dest_path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        src = self._resolve(bucket, object_name)
        shutil.copy2(src, dest_path)
        return dest_path

    def list_objects(self, bucket: str, prefix: str = "") -> list[str]:
        bucket_dir = self._base / bucket
        if not bucket_dir.exists():
            return []
        all_files = list(bucket_dir.rglob("*"))
        names = [
            str(p.relative_to(bucket_dir)).replace("\\", "/")
            for p in all_files if p.is_file()
        ]
        return [n for n in names if n.startswith(prefix)]

    def object_exists(self, bucket: str, object_name: str) -> bool:
        return self._resolve(bucket, object_name).exists()

    def ensure_bucket(self, bucket: str) -> None:
        (self._base / bucket).mkdir(parents=True, exist_ok=True)
        log.info("LocalStorage: ensured bucket dir %s", self._base / bucket)


# ─────────────────────────────────────────────────────────────────────────────
# Factory
# ─────────────────────────────────────────────────────────────────────────────
_storage_instance = None


def get_storage() -> MinIOStorage | LocalStorage:
    """
    Return the active storage backend singleton.

    Backend is determined once at first call from STORAGE_BACKEND env var.
    """
    global _storage_instance
    if _storage_instance is not None:
        return _storage_instance

    from minio_config import STORAGE_BACKEND, get_minio_client
    from pathlib import Path

    if STORAGE_BACKEND == "minio":
        client = get_minio_client()
        _storage_instance = MinIOStorage(client)
        log.info("Storage backend: MinIO @ %s", __import__("minio_config").MINIO_ENDPOINT)
    else:
        project_root      = Path(__file__).resolve().parent.parent
        _storage_instance = LocalStorage(project_root / "buckets")
        log.info("Storage backend: LocalStorage (filesystem)")

    return _storage_instance
