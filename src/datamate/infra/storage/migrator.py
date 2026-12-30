"""Idempotent Versioned SQL Migration Runner for Production PostgreSQL & SQLite Catalogs.

Tracks applied migrations with SHA-256 checksums in `schema_migrations`, rejects mutated
already-applied files, and applies pending `migrations/NNN_*.sql` files in lexical order.
"""

from __future__ import annotations

import hashlib
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path


@dataclass
class MigrationResult:
    applied: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _split_sql_statements(sql_text: str) -> list[str]:
    stmts: list[str] = []
    cur: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        cur.append(line)
        if stripped.endswith(";"):
            stmts.append("\n".join(cur).strip())
            cur = []
    if cur:
        tail = "\n".join(cur).strip()
        if tail:
            stmts.append(tail)
    return stmts


def apply_sqlite_migrations(db_path: Path, migrations_dir: Path) -> MigrationResult:
    """Apply all pending `*.sql` migrations idempotently to a SQLite database."""
    res = MigrationResult()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in migrations_dir.glob("*.sql") if p.is_file())

    con = sqlite3.connect(str(db_path), timeout=30.0)
    try:
        con.execute("PRAGMA journal_mode=WAL;")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                checksum TEXT NOT NULL,
                applied_at TEXT NOT NULL
            )
            """
        )
        applied_map = {
            str(r[0]): str(r[1])
            for r in con.execute("SELECT version, checksum FROM schema_migrations").fetchall()
        }
        for fp in files:
            ver = fp.name
            sql = fp.read_text(encoding="utf-8")
            chk = _sha256_text(sql)
            if ver in applied_map:
                if applied_map[ver] != chk:
                    raise RuntimeError(
                        f"Migration checksum mismatch for already-applied '{ver}' "
                        f"(expected {applied_map[ver][:12]}, got {chk[:12]})."
                    )
                res.skipped.append(ver)
                continue
            with con:
                con.executescript(sql)
                con.execute(
                    "INSERT INTO schema_migrations (version, checksum, applied_at) VALUES (?, ?, ?)",
                    (ver, chk, datetime.now(timezone.utc).isoformat()),
                )
            res.applied.append(ver)
    finally:
        con.close()
    return res


def apply_postgres_migrations(dsn: str, migrations_dir: Path) -> MigrationResult:
    """Apply all pending `*.sql` migrations idempotently to PostgreSQL using psycopg."""
    try:
        import psycopg  # type: ignore[import-untyped]
    except ImportError as exc:
        raise RuntimeError("Install 'psycopg[binary]' to run PostgreSQL migrations.") from exc

    res = MigrationResult()
    files = sorted(p for p in migrations_dir.glob("*.sql") if p.is_file())
    with psycopg.connect(dsn) as con:
        with con.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    checksum TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            cur.execute("SELECT version, checksum FROM schema_migrations")
            applied_map = {str(r[0]): str(r[1]) for r in cur.fetchall()}
        con.commit()

        for fp in files:
            ver = fp.name
            sql = fp.read_text(encoding="utf-8")
            chk = _sha256_text(sql)
            if ver in applied_map:
                if applied_map[ver] != chk:
                    raise RuntimeError(f"Migration checksum mismatch for '{ver}'.")
                res.skipped.append(ver)
                continue
            with con.cursor() as cur:
                for stmt in _split_sql_statements(sql):
                    cur.execute(stmt)
                cur.execute(
                    "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                    (ver, chk),
                )
            con.commit()
            res.applied.append(ver)
    return res
