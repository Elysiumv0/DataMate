"""Download official BIRD Mini-Dev (2026 updated 500 SQLite queries + 11 SQLite databases) into data/bird_mini_dev/."""

from __future__ import annotations

import sys
import zipfile
from pathlib import Path

import httpx

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

JSONL_URL = "https://huggingface.co/datasets/birdsql/bird_mini_dev/resolve/main/data/mini_dev_sqlite.jsonl"
ZIP_URL = "https://bird-bench.oss-cn-beijing.aliyuncs.com/minidev.zip"


def main() -> None:
    dst = Path("data/bird_mini_dev")
    dst.mkdir(parents=True, exist_ok=True)

    jsonl_path = dst / "mini_dev_sqlite.jsonl"
    if not jsonl_path.exists():
        print(f"Downloading {JSONL_URL} ...")
        r = httpx.get(JSONL_URL, follow_redirects=True, timeout=60.0)
        r.raise_for_status()
        jsonl_path.write_bytes(r.content)
    lines = [ln for ln in jsonl_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    print(f"mini_dev_sqlite.jsonl ready: {len(lines)} cases")

    existing_dbs = sorted(dst.rglob("*.sqlite"))
    if len(existing_dbs) >= 11:
        print(f"SQLite databases already extracted ({len(existing_dbs)} files): {[p.name for p in existing_dbs]}")
        return

    zip_path = dst / "minidev.zip"
    if not zip_path.exists() or zip_path.stat().st_size < 100_000_000:
        print(f"Downloading {ZIP_URL} (~764 MB) ...")
        with httpx.stream("GET", ZIP_URL, follow_redirects=True, timeout=600.0) as resp:
            resp.raise_for_status()
            total = int(resp.headers.get("content-length") or 0)
            written = 0
            last_mb = 0
            with zip_path.open("wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    fh.write(chunk)
                    written += len(chunk)
                    mb = written // (50 * 1024 * 1024)
                    if mb > last_mb:
                        last_mb = mb
                        pct = f" ({written * 100.0 / total:.1f}%)" if total else ""
                        print(f"  downloaded {written / 1024 / 1024:.0f} MB{pct}", flush=True)
    print(f"Extracting {zip_path} ({zip_path.stat().st_size / 1024 / 1024:.1f} MB) ...")
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(dst)
    dbs = sorted(dst.rglob("*.sqlite"))
    print(f"Extracted {len(dbs)} SQLite databases: {[p.name for p in dbs]}")


if __name__ == "__main__":
    main()
