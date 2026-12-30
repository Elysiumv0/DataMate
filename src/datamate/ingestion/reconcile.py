"""Pre-Publish Quality & Reconciliation Gate (Write-Audit-Publish invariant enforcement)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from datamate.core.contracts.data import SilverTableArtifact
from datamate.infra.storage.object_store import ObjectStore
from datamate.ingestion.merge import MergeResult


class ReconciliationError(RuntimeError):
    """Raised when Bronze/Silver/Merge/Gold row counts, money checksums, or RBAC isolation fail."""


@dataclass
class TableReconciliation:
    table_name: str
    row_conservation_ok: bool
    merge_conservation_ok: bool
    silver_rows: int
    gold_rows: int
    numeric_checks: dict[str, dict[str, float]] = field(default_factory=dict)
    passed: bool = True
    failures: list[str] = field(default_factory=list)


@dataclass
class ReconciliationReport:
    passed: bool
    tables: list[TableReconciliation] = field(default_factory=list)
    role_db_checks: dict[str, list[str]] = field(default_factory=dict)
    failures: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "failures": list(self.failures),
            "tables": [
                {
                    "table_name": t.table_name,
                    "row_conservation_ok": t.row_conservation_ok,
                    "merge_conservation_ok": t.merge_conservation_ok,
                    "silver_rows": t.silver_rows,
                    "gold_rows": t.gold_rows,
                    "numeric_checks": t.numeric_checks,
                    "passed": t.passed,
                    "failures": t.failures,
                }
                for t in self.tables
            ],
            "role_db_checks": dict(self.role_db_checks),
        }


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def reconcile_silver_and_gold(
    *,
    silver_tables: list[SilverTableArtifact],
    object_store: ObjectStore,
    gold_duckdb_path: Path,
    merge_results: dict[str, MergeResult] | None = None,
    role_db_paths: dict[str, Path] | None = None,
    role_restricted_columns: dict[str, dict[str, set[str]]] | None = None,
    role_restricted_tables: dict[str, set[str]] | None = None,
) -> ReconciliationReport:
    """Strictly reconcile Bronze->Silver, Upsert/Merge Balance, Silver->Gold sums, and physical RBAC BEFORE publish."""
    table_reports: list[TableReconciliation] = []
    all_failures: list[str] = []

    con = duckdb.connect(str(gold_duckdb_path), read_only=True)
    try:
        for tbl in silver_tables:
            t_fails: list[str] = []
            conserved = bool(tbl.row_conservation.conserved)
            if not conserved:
                t_fails.append(
                    f"Row conservation broken on '{tbl.table_name}': "
                    f"bronze={tbl.row_conservation.bronze_raw_rows}, silver={tbl.row_conservation.silver_valid_rows}"
                )

            # Upsert / Order-Group-Replace conservation equations
            merge_ok = True
            mres = (merge_results or {}).get(tbl.table_name)
            if mres is not None:
                if not mres.incoming_accounted_ok:
                    merge_ok = False
                    t_fails.append(
                        f"Incoming batch merge accounting mismatch on '{tbl.table_name}': "
                        f"incoming={mres.incoming_rows} != ins({mres.inserted_rows})+upd({mres.updated_rows})"
                        f"+unch({mres.unchanged_rows})+stale({mres.skipped_stale_incoming_rows})"
                    )
                if not mres.table_balance_ok:
                    merge_ok = False
                    t_fails.append(
                        f"Merged table balance mismatch on '{tbl.table_name}': "
                        f"merged={mres.merged_rows} != prior({mres.prior_rows})+ins({mres.inserted_rows})-del({mres.deleted_rows})"
                    )

            parquet_path = object_store.resolve_path(tbl.parquet_object_key)
            q_tbl = _quote_ident(tbl.table_name)
            s_con = duckdb.connect(":memory:")
            try:
                silver_rows = int(
                    s_con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(parquet_path)]).fetchone()[0]
                )
                gold_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_tbl}").fetchone()[0])
                if silver_rows != gold_rows or silver_rows != tbl.row_count:
                    t_fails.append(
                        f"Row count mismatch on '{tbl.table_name}': "
                        f"manifest={tbl.row_count}, silver_parquet={silver_rows}, gold_duckdb={gold_rows}"
                    )
                if mres is not None and gold_rows != mres.merged_rows:
                    merge_ok = False
                    t_fails.append(
                        f"Gold vs merged row mismatch on '{tbl.table_name}': gold={gold_rows}, merged={mres.merged_rows}"
                    )

                # Reconcile exact SUM() across every numeric (money/qty/measure) column
                numeric_checks: dict[str, dict[str, float]] = {}
                for col in tbl.columns:
                    if col.inferred_type not in ("integer", "float") or col.is_empty_column:
                        continue
                    qc = _quote_ident(col.name)
                    s_sum_raw = s_con.execute(
                        f"SELECT COALESCE(SUM(CAST({qc} AS DOUBLE)), 0.0) FROM read_parquet(?)",
                        [str(parquet_path)],
                    ).fetchone()[0]
                    g_sum_raw = con.execute(
                        f"SELECT COALESCE(SUM(CAST({qc} AS DOUBLE)), 0.0) FROM {q_tbl}"
                    ).fetchone()[0]
                    s_sum = float(s_sum_raw or 0.0)
                    g_sum = float(g_sum_raw or 0.0)
                    diff = abs(s_sum - g_sum)
                    tol = max(1e-4, 1e-9 * abs(s_sum))
                    numeric_checks[col.name] = {"silver_sum": s_sum, "gold_sum": g_sum, "diff": diff}
                    if diff > tol:
                        t_fails.append(
                            f"Numeric sum mismatch on '{tbl.table_name}.{col.name}': "
                            f"silver={s_sum}, gold={g_sum}, diff={diff}"
                        )
            finally:
                s_con.close()

            tr = TableReconciliation(
                table_name=tbl.table_name,
                row_conservation_ok=conserved,
                merge_conservation_ok=merge_ok,
                silver_rows=silver_rows,
                gold_rows=gold_rows,
                numeric_checks=numeric_checks,
                passed=(len(t_fails) == 0),
                failures=t_fails,
            )
            table_reports.append(tr)
            all_failures.extend(t_fails)

        # Verify physical RBAC isolation + shared-table reconciliation on every role-scoped DuckDB database
        role_checks: dict[str, list[str]] = {}
        if role_db_paths:
            for role, r_path in role_db_paths.items():
                r_fails: list[str] = []
                r_con = duckdb.connect(str(r_path), read_only=True)
                try:
                    existing_tables = {
                        str(r[0]).lower()
                        for r in r_con.execute(
                            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
                        ).fetchall()
                    }
                    forbidden_tbls = (role_restricted_tables or {}).get(role, set())
                    for ft in forbidden_tbls:
                        ft_l = ft.lower()
                        if ft_l in existing_tables or f"_dm_dedup_{ft_l}" in existing_tables:
                            r_fails.append(f"RBAC leak: restricted table '{ft}' exists in role DB '{role}'")

                    forbidden_cols_by_tbl = (role_restricted_columns or {}).get(role, {})
                    for tname, fcols in forbidden_cols_by_tbl.items():
                        fcols_l = {c.lower() for c in fcols}
                        for check_t in (tname, f"_dm_dedup_{tname}"):
                            if check_t.lower() not in existing_tables:
                                continue
                            actual_cols = {
                                str(r[1]).lower()
                                for r in r_con.execute(f"PRAGMA table_info({_quote_ident(check_t)})").fetchall()
                            }
                            leaked = actual_cols & fcols_l
                            if leaked:
                                r_fails.append(
                                    f"RBAC leak: restricted columns {sorted(leaked)} present in '{role}' DB '{check_t}'"
                                )
                        # Ensure restricted columns never leaked into _dm_entity_index or _dm_table_catalog
                        if "_dm_entity_index" in existing_tables and fcols_l:
                            ent_cols = {
                                str(r[0]).lower()
                                for r in r_con.execute(
                                    "SELECT DISTINCT column_name FROM _dm_entity_index WHERE LOWER(table_name) = ?",
                                    [tname.lower()],
                                ).fetchall()
                            }
                            leaked_ent = ent_cols & fcols_l
                            if leaked_ent:
                                r_fails.append(
                                    f"RBAC leak: restricted columns {sorted(leaked_ent)} leaked into _dm_entity_index of '{role}'"
                                )
                finally:
                    r_con.close()
                role_checks[role] = r_fails
                all_failures.extend(r_fails)
    finally:
        con.close()

    return ReconciliationReport(
        passed=(len(all_failures) == 0),
        tables=table_reports,
        role_db_checks=role_checks,
        failures=all_failures,
    )
