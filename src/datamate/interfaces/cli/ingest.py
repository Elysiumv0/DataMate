"""CLI entrypoints for DataMate Data Engineering pipeline."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from datamate.core.config import DataMateConfig
from datamate.ingestion.pipeline import IngestPipeline
from datamate.infra.observability.logging import configure_logging


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="datamate-ingest",
        description="Run Medallion DE ingest (Bronze -> Silver -> DQ -> Gold DuckDB) for a workspace directory.",
    )
    parser.add_argument("--workspace-id", required=True, help="Tenant/business workspace identifier")
    parser.add_argument("--input-dir", required=True, type=Path, help="Directory with CSV/XLSX/SQLite files")
    parser.add_argument("--data-root", default=Path(".datamate"), type=Path, help="Local storage root")
    parser.add_argument("--force", action="store_true", help="Bypass idempotency cache")
    parser.add_argument("--metrics", action="store_true", help="Print Prometheus metrics after ingest")
    args = parser.parse_args(argv)

    configure_logging(json_output=True, level="INFO")
    cfg = DataMateConfig(data_root=args.data_root)
    pipeline = IngestPipeline(config=cfg)
    manifest, dq = pipeline.ingest_directory(
        workspace_id=args.workspace_id,
        directory=args.input_dir,
        force_reingest=args.force,
    )

    summary = {
        "snapshot_id": manifest.snapshot_id,
        "workspace_id": manifest.workspace_id,
        "reused_from_idempotency": manifest.reused_from_idempotency,
        "elapsed_seconds": manifest.elapsed_seconds,
        "dq_status": dq.overall_status,
        "all_rows_conserved": dq.all_rows_conserved,
        "total_tables": dq.total_tables,
        "total_silver_rows": dq.total_silver_rows,
        "total_quarantined_rows": dq.total_quarantined_rows,
        "entity_index_count": manifest.entity_index_count,
        "relationship_count": manifest.relationship_count,
        "negative_guardrail_count": manifest.negative_guardrail_count,
        "gold_duckdb_key": manifest.gold_duckdb_key,
        "semantic_model_key": manifest.semantic_model_key,
        "alerts": [a.model_dump() for a in dq.alerts],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if args.metrics:
        print("\n# --- PROMETHEUS METRICS ---")
        print(pipeline.metrics.render_prometheus())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
