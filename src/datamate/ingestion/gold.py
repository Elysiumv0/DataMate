"""Gold tier materialization: DuckDB analytical database, Entity Index, and Semantic Model (MDL/YAML)."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import duckdb
import pyarrow as pa

from datamate.core.contracts.data import SilverTableArtifact, WorkspaceSemanticModel
from datamate.core.text import fold_vietnamese
from datamate.ingestion.semantic import build_workspace_semantic_model, render_semantic_model_yaml
from datamate.infra.storage.object_store import ObjectStore


def materialize_gold_duckdb(
    *,
    workspace_id: str,
    snapshot_id: str,
    silver_tables: list[SilverTableArtifact],
    object_store: ObjectStore,
    max_entities_per_column: int = 5000,
) -> tuple[str, str, int, WorkspaceSemanticModel]:
    """Materialize Silver Parquet artifacts into DuckDB + Entity Index + Gold Semantic Model.

    Returns (gold_duckdb_key, semantic_model_yaml_key, indexed_entity_count, semantic_model).
    """
    gold_key = f"workspaces/{workspace_id}/gold/{snapshot_id}/workspace.duckdb"
    semantic_yaml_key = f"workspaces/{workspace_id}/gold/{snapshot_id}/semantic_model.yaml"
    semantic_json_key = f"workspaces/{workspace_id}/gold/{snapshot_id}/semantic_model.json"
    with tempfile.TemporaryDirectory(prefix="dm_gold_") as td:
        tmp_db = Path(td) / "workspace.duckdb"
        con = duckdb.connect(str(tmp_db))
        try:
            con.execute(
                """
                CREATE TABLE _dm_table_catalog (
                    table_name VARCHAR,
                    column_name VARCHAR,
                    original_column_name VARCHAR,
                    inferred_type VARCHAR,
                    non_null_count BIGINT,
                    null_count BIGINT,
                    distinct_count BIGINT,
                    min_value VARCHAR,
                    max_value VARCHAR,
                    date_coverage_min VARCHAR,
                    date_coverage_max VARCHAR,
                    forward_filled_cells BIGINT
                );
                """
            )
            con.execute(
                """
                CREATE TABLE _dm_entity_index (
                    table_name VARCHAR,
                    column_name VARCHAR,
                    original_column_name VARCHAR,
                    raw_value VARCHAR,
                    folded_value VARCHAR,
                    row_freq BIGINT
                );
                """
            )

            entity_rows: list[tuple[str, str, str, str, str, int]] = []
            catalog_rows: list[tuple[object, ...]] = []

            for tbl in silver_tables:
                parquet_path = object_store.resolve_path(tbl.parquet_object_key)
                safe_t = tbl.table_name.replace('"', '""')
                con.execute(
                    f'CREATE TABLE "{safe_t}" AS SELECT * FROM read_parquet(?)',
                    [str(parquet_path)],
                )

                if tbl.quarantine_object_key:
                    q_path = object_store.resolve_path(tbl.quarantine_object_key)
                    con.execute(
                        f'CREATE TABLE "_dm_quarantine_{safe_t}" AS SELECT * FROM read_parquet(?)',
                        [str(q_path)],
                    )

                for col in tbl.columns:
                    catalog_rows.append(
                        (
                            tbl.table_name,
                            col.name,
                            col.original_name,
                            col.inferred_type,
                            col.non_null_count,
                            col.null_count,
                            col.distinct_count,
                            col.min_value,
                            col.max_value,
                            tbl.date_coverage_min,
                            tbl.date_coverage_max,
                            col.forward_filled_cells,
                        )
                    )
                    # Index useful string columns (products, categories, customers, statuses, units, etc.)
                    if (
                        col.inferred_type == "string"
                        and not col.is_empty_column
                        and 1 <= col.distinct_count <= max_entities_per_column
                        and not col.name.startswith("_dm_")
                    ):
                        safe_c = col.name.replace('"', '""')
                        freq_rows = con.execute(
                            f'''
                            SELECT "{safe_c}", COUNT(*) AS freq
                            FROM "{safe_t}"
                            WHERE "{safe_c}" IS NOT NULL AND LENGTH(TRIM("{safe_c}")) > 0
                            GROUP BY 1
                            ORDER BY freq DESC
                            LIMIT ?
                            ''',
                            [max_entities_per_column],
                        ).fetchall()
                        for raw_val, freq in freq_rows:
                            raw_s = str(raw_val)
                            # Skip very long free-text notes/descriptions (>120 chars) from entity index
                            if len(raw_s) > 120:
                                continue
                            folded = fold_vietnamese(raw_s)
                            if folded:
                                entity_rows.append(
                                    (tbl.table_name, col.name, col.original_name, raw_s, folded, int(freq))
                                )

            if catalog_rows:
                cat_cols = list(zip(*catalog_rows))
                cat_pa = pa.table(
                    {
                        "table_name": pa.array(cat_cols[0], type=pa.string()),
                        "column_name": pa.array(cat_cols[1], type=pa.string()),
                        "original_column_name": pa.array(cat_cols[2], type=pa.string()),
                        "inferred_type": pa.array(cat_cols[3], type=pa.string()),
                        "non_null_count": pa.array(cat_cols[4], type=pa.int64()),
                        "null_count": pa.array(cat_cols[5], type=pa.int64()),
                        "distinct_count": pa.array(cat_cols[6], type=pa.int64()),
                        "min_value": pa.array(cat_cols[7], type=pa.string()),
                        "max_value": pa.array(cat_cols[8], type=pa.string()),
                        "date_coverage_min": pa.array(cat_cols[9], type=pa.string()),
                        "date_coverage_max": pa.array(cat_cols[10], type=pa.string()),
                        "forward_filled_cells": pa.array(cat_cols[11], type=pa.int64()),
                    }
                )
                con.register("_tmp_cat_pa", cat_pa)
                con.execute("INSERT INTO _dm_table_catalog SELECT * FROM _tmp_cat_pa")
                con.unregister("_tmp_cat_pa")

            if entity_rows:
                ent_cols = list(zip(*entity_rows))
                ent_pa = pa.table(
                    {
                        "table_name": pa.array(ent_cols[0], type=pa.string()),
                        "column_name": pa.array(ent_cols[1], type=pa.string()),
                        "original_column_name": pa.array(ent_cols[2], type=pa.string()),
                        "raw_value": pa.array(ent_cols[3], type=pa.string()),
                        "folded_value": pa.array(ent_cols[4], type=pa.string()),
                        "row_freq": pa.array(ent_cols[5], type=pa.int64()),
                    }
                )
                con.register("_tmp_ent_pa", ent_pa)
                con.execute("INSERT INTO _dm_entity_index SELECT * FROM _tmp_ent_pa")
                con.unregister("_tmp_ent_pa")

            # Build Gold Semantic Layer (PK/FK/Grain, Duplicate Audit, Fan-out Guards, Negative Guardrails)
            semantic_model = build_workspace_semantic_model(
                con=con,
                workspace_id=workspace_id,
                snapshot_id=snapshot_id,
                silver_tables=silver_tables,
            )

            # Materialize semantic metadata tables inside DuckDB for instant Agent introspection
            con.execute(
                """
                CREATE TABLE _dm_semantic_tables (
                    table_name VARCHAR,
                    table_role VARCHAR,
                    grain VARCHAR,
                    row_count BIGINT,
                    primary_key_candidates VARCHAR,
                    order_key_column VARCHAR,
                    avg_rows_per_order DOUBLE,
                    exact_duplicate_rows BIGINT,
                    duplicate_policy VARCHAR,
                    date_coverage_min VARCHAR,
                    date_coverage_max VARCHAR,
                    order_level_columns VARCHAR,
                    line_level_columns VARCHAR
                );
                CREATE TABLE _dm_semantic_relationships (
                    from_table VARCHAR,
                    from_column VARCHAR,
                    to_table VARCHAR,
                    to_column VARCHAR,
                    key_family VARCHAR,
                    cardinality VARCHAR,
                    overlap_ratio DOUBLE,
                    matched_distinct_values BIGINT,
                    fanout_risk BOOLEAN,
                    join_warning VARCHAR
                );
                CREATE TABLE _dm_negative_guardrails (
                    code VARCHAR,
                    domain VARCHAR,
                    reason VARCHAR
                );
                """
            )

            if semantic_model.tables:
                st_pa = pa.table(
                    {
                        "table_name": pa.array([t.table_name for t in semantic_model.tables], type=pa.string()),
                        "table_role": pa.array([t.table_role for t in semantic_model.tables], type=pa.string()),
                        "grain": pa.array([t.grain for t in semantic_model.tables], type=pa.string()),
                        "row_count": pa.array([t.row_count for t in semantic_model.tables], type=pa.int64()),
                        "primary_key_candidates": pa.array(
                            [json.dumps(t.primary_key_candidates) for t in semantic_model.tables], type=pa.string()
                        ),
                        "order_key_column": pa.array([t.order_key_column for t in semantic_model.tables], type=pa.string()),
                        "avg_rows_per_order": pa.array([t.avg_rows_per_order for t in semantic_model.tables], type=pa.float64()),
                        "exact_duplicate_rows": pa.array([t.exact_duplicate_rows for t in semantic_model.tables], type=pa.int64()),
                        "duplicate_policy": pa.array([t.duplicate_policy for t in semantic_model.tables], type=pa.string()),
                        "date_coverage_min": pa.array([t.date_coverage_min for t in semantic_model.tables], type=pa.string()),
                        "date_coverage_max": pa.array([t.date_coverage_max for t in semantic_model.tables], type=pa.string()),
                        "order_level_columns": pa.array(
                            [json.dumps(t.order_level_columns) for t in semantic_model.tables], type=pa.string()
                        ),
                        "line_level_columns": pa.array(
                            [json.dumps(t.line_level_columns) for t in semantic_model.tables], type=pa.string()
                        ),
                    }
                )
                con.register("_tmp_st_pa", st_pa)
                con.execute("INSERT INTO _dm_semantic_tables SELECT * FROM _tmp_st_pa")
                con.unregister("_tmp_st_pa")

            if semantic_model.relationships:
                sr_pa = pa.table(
                    {
                        "from_table": pa.array([r.from_table for r in semantic_model.relationships], type=pa.string()),
                        "from_column": pa.array([r.from_column for r in semantic_model.relationships], type=pa.string()),
                        "to_table": pa.array([r.to_table for r in semantic_model.relationships], type=pa.string()),
                        "to_column": pa.array([r.to_column for r in semantic_model.relationships], type=pa.string()),
                        "key_family": pa.array([r.key_family for r in semantic_model.relationships], type=pa.string()),
                        "cardinality": pa.array([r.cardinality for r in semantic_model.relationships], type=pa.string()),
                        "overlap_ratio": pa.array([r.overlap_ratio for r in semantic_model.relationships], type=pa.float64()),
                        "matched_distinct_values": pa.array(
                            [r.matched_distinct_values for r in semantic_model.relationships], type=pa.int64()
                        ),
                        "fanout_risk": pa.array([r.fanout_risk for r in semantic_model.relationships], type=pa.bool_()),
                        "join_warning": pa.array([r.join_warning for r in semantic_model.relationships], type=pa.string()),
                    }
                )
                con.register("_tmp_sr_pa", sr_pa)
                con.execute("INSERT INTO _dm_semantic_relationships SELECT * FROM _tmp_sr_pa")
                con.unregister("_tmp_sr_pa")

            if semantic_model.negative_guardrails:
                ng_pa = pa.table(
                    {
                        "code": pa.array([g.code for g in semantic_model.negative_guardrails], type=pa.string()),
                        "domain": pa.array([g.domain for g in semantic_model.negative_guardrails], type=pa.string()),
                        "reason": pa.array([g.reason for g in semantic_model.negative_guardrails], type=pa.string()),
                    }
                )
                con.register("_tmp_ng_pa", ng_pa)
                con.execute("INSERT INTO _dm_negative_guardrails SELECT * FROM _tmp_ng_pa")
                con.unregister("_tmp_ng_pa")

            # Create companion deduplicated views when order-scoped tables have exact export-error duplicates
            silver_by_name = {t.table_name: t for t in silver_tables}
            for spec in semantic_model.tables:
                if spec.duplicate_policy == "dedup_within_order" and spec.exact_duplicate_rows > 0:
                    tbl_art = silver_by_name[spec.table_name]
                    biz_cols = [
                        c.name for c in tbl_art.columns if not c.is_empty_column and not c.name.startswith("_dm_")
                    ]
                    if biz_cols:
                        safe_t = spec.table_name.replace('"', '""')
                        col_sql = ", ".join(f'"{c.replace(chr(34), chr(34) * 2)}"' for c in biz_cols)
                        con.execute(
                            f'CREATE VIEW "_dm_dedup_{safe_t}" AS SELECT DISTINCT {col_sql} FROM "{safe_t}"'
                        )

            con.execute("CHECKPOINT;")
        finally:
            con.close()

        object_store.put_file(gold_key, tmp_db)
        object_store.put_bytes(
            semantic_yaml_key, render_semantic_model_yaml(semantic_model).encode("utf-8")
        )
        object_store.put_bytes(
            semantic_json_key,
            json.dumps(semantic_model.model_dump(), ensure_ascii=False, indent=2).encode("utf-8"),
        )
        return gold_key, semantic_yaml_key, len(entity_rows), semantic_model
