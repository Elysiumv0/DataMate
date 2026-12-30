"""ObjectStore protocol and atomic, path-safe LocalObjectStore (S3/MinIO-compatible key layout)."""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from pathlib import Path
from typing import Protocol, runtime_checkable


@runtime_checkable
class ObjectStore(Protocol):
    """Abstract immutable object storage interface (LocalFS now, S3/MinIO at scale)."""

    def put_bytes(self, key: str, data: bytes) -> str:
        """Write immutable bytes and return SHA-256 hex digest."""
        ...

    def put_file(self, key: str, src_path: Path) -> str:
        """Copy local file atomically into object store and return SHA-256 hex digest."""
        ...

    def get_bytes(self, key: str) -> bytes:
        ...

    def resolve_path(self, key: str) -> Path:
        """Return readable local path (for DuckDB/Parquet direct read or local cache)."""
        ...

    def exists(self, key: str) -> bool:
        ...

    def list_prefix(self, prefix: str) -> list[str]:
        ...

    def delete_key(self, key: str) -> bool:
        ...

    def delete_prefix(self, prefix: str) -> int:
        ...


class LocalObjectStore:
    """Atomic, path-traversal-guarded filesystem ObjectStore."""

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _safe_target(self, key: str) -> Path:
        norm_key = key.replace("\\", "/").lstrip("/")
        if ".." in norm_key.split("/"):
            raise ValueError(f"Path traversal blocked in object key: {key!r}")
        target = (self.root / norm_key).resolve()
        if target != self.root and self.root not in target.parents:
            raise ValueError(f"Object key escapes storage root: {key!r}")
        return target

    def put_bytes(self, key: str, data: bytes) -> str:
        target = self._safe_target(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(data).hexdigest()
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".tmp_")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp_name, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise
        return digest

    def put_file(self, key: str, src_path: Path) -> str:
        target = self._safe_target(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        h = hashlib.sha256()
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".tmp_")
        try:
            with open(src_path, "rb") as src, os.fdopen(fd, "wb") as dst:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    h.update(chunk)
                    dst.write(chunk)
            os.replace(tmp_name, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise
        return h.hexdigest()

    def get_bytes(self, key: str) -> bytes:
        return self._safe_target(key).read_bytes()

    def resolve_path(self, key: str) -> Path:
        return self._safe_target(key)

    def exists(self, key: str) -> bool:
        return self._safe_target(key).exists()

    def list_prefix(self, prefix: str) -> list[str]:
        base = self._safe_target(prefix)
        if not base.exists():
            return []
        if base.is_file():
            return [base.relative_to(self.root).as_posix()]
        return sorted(
            p.relative_to(self.root).as_posix()
            for p in base.rglob("*")
            if p.is_file() and not p.name.startswith(".tmp_")
        )

    def delete_key(self, key: str) -> bool:
        target = self._safe_target(key)
        if target.is_file():
            target.unlink()
            return True
        return False

    def delete_prefix(self, prefix: str) -> int:
        base = self._safe_target(prefix)
        if not base.exists():
            return 0
        if base.is_file():
            base.unlink()
            return 1
        files = [p for p in base.rglob("*") if p.is_file()]
        count = len(files)
        shutil.rmtree(base)
        return count
