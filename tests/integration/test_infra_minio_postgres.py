"""Live infrastructure integration tests against real MinIO (S3) and PostgreSQL.

Skipped automatically in unit runs unless live endpoints are configured via env vars:
  - DATAMATE_TEST_S3_ENDPOINT (e.g. http://127.0.0.1:9000)
  - DATAMATE_TEST_S3_ACCESS_KEY
  - DATAMATE_TEST_S3_SECRET_KEY
  - DATAMATE_TEST_POSTGRES_DSN (e.g. postgresql://datamate:...@127.0.0.1:5432/datamate)

Run with Docker stack up (`docker compose up -d`):
  pytest -m infra -v
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

from datamate.core.config import DataMateConfig
from datamate.infra.storage.backup import purge_workspace_data
from datamate.infra.storage.postgres_catalog_store import PostgresCatalogStore
from datamate.infra.storage.s3_object_store import S3ObjectStore
from datamate.ingestion.pipeline import IngestPipeline


@pytest.mark.infra
def test_live_minio_and_postgres_end_to_end(tmp_path: Path) -> None:
    s3_endpoint = os.getenv("DATAMATE_TEST_S3_ENDPOINT")
    s3_ak = os.getenv("DATAMATE_TEST_S3_ACCESS_KEY")
    s3_sk = os.getenv("DATAMATE_TEST_S3_SECRET_KEY")
    pg_dsn = os.getenv("DATAMATE_TEST_POSTGRES_DSN")

    if not (s3_endpoint and s3_ak and s3_sk and pg_dsn):
        pytest.skip(
            "Live MinIO/Postgres env vars not set "
            "(set DATAMATE_TEST_S3_ENDPOINT, DATAMATE_TEST_S3_ACCESS_KEY, "
            "DATAMATE_TEST_S3_SECRET_KEY, DATAMATE_TEST_POSTGRES_DSN)."
        )

    ws_id = f"ws_infra_{uuid.uuid4().hex[:8]}"
    s3 = S3ObjectStore(
        bucket="datamate-infra-test",
        endpoint_url=s3_endpoint,
        access_key=s3_ak,
        secret_key=s3_sk,
        cache_dir=tmp_path / "s3_cache",
    )
    pg = PostgresCatalogStore(pg_dsn)
    cfg = DataMateConfig(data_root=tmp_path / ".datamate")
    pipe = IngestPipeline(cfg, object_store=s3, catalog_store=pg)

    csv_path = tmp_path / "orders.csv"
    csv_path.write_text(
        "order_id,ngay,san_pham,thanh_tien\nDH01,2026-06-01,Ca phe,50000\nDH02,2026-06-02,Tra dao,45000\n",
        encoding="utf-8",
    )
    try:
        snap1, _ = pipe.ingest_files(workspace_id=ws_id, input_files=[("orders.csv", csv_path)])
        assert snap1.reconciliation_passed is True
        active = pg.get_active_snapshot(ws_id)
        assert active is not None and active["snapshot_id"] == snap1.snapshot_id
        assert s3.exists(snap1.gold_duckdb_key)
    finally:
        purge_workspace_data(workspace_id=ws_id, object_store=s3, catalog_store=pg)
        assert pg.get_active_snapshot(ws_id) is None
        assert s3.list_prefix(f"workspaces/{ws_id}") == []
