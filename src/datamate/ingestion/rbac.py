"""Zero-Trust Tag-Based RBAC, Taint Propagation, Approved Marts, and Physical Per-Role DuckDB Materialization.

Security invariants enforced by construction:
1. Default-Deny (Fail-Closed): any table/column with `classification_status='unreviewed'` (including newly
   drifted columns) is HIDDEN from every role except `owner`.
2. Tag Propagation (Taint Inheritance): derived objects (`_dm_dedup_*`, `_dm_entity_index`, `_dm_table_catalog`,
   and Approved Marts) inherit the union of source column tags; any unreviewed source column restricts the mart
   strictly to `owner`.
3. Physical Role Isolation: each role gets its own immutable DuckDB database file where unauthorized tables,
   columns, marts, and entity-index values physically DO NOT EXIST.
"""

from __future__ import annotations

import json
import re
import tempfile
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel, Field

from datamate.core.contracts.data import SilverTableArtifact
from datamate.infra.storage.object_store import ObjectStore

VALID_SENSITIVITY_TAGS = frozenset({"public_ops", "pii", "financial_sensitive", "hr_payroll"})

_PII_COL_RE = re.compile(
    r"(^|_)(sdt|dien_thoai|so_dien_thoai|phone|cccd|cmnd|email|dia_chi|address|ngay_sinh|dob|so_tk|tai_khoan)(_|$)",
    re.IGNORECASE,
)
_FIN_COL_RE = re.compile(
    r"(^|_)(gia_von|von|lai_gop|loi_nhuan|chi_phi|gia_nhap|cost|profit|margin)(_|$)",
    re.IGNORECASE,
)
_HR_TBL_OR_COL_RE = re.compile(
    r"(^|_)(luong|bang_luong|thuong|phu_cap|bhxh|payroll|salary|nhan_su)(_|$)",
    re.IGNORECASE,
)


class ColumnClassification(BaseModel):
    """Data sensitivity classification for a single (table, column) pair."""

    table_name: str
    column_name: str
    tags: list[str] = Field(default_factory=list, description="Sensitivity tags: public_ops | pii | financial_sensitive | hr_payroll")
    review_status: str = Field(
        default="unreviewed",
        description="unreviewed (fail-closed: hidden from non-owners) | approved",
    )


class RolePolicy(BaseModel):
    """Declarative role permission policy (industry-agnostic, zero hardcoded role logic in engine)."""

    role_id: str
    is_owner: bool = False
    allowed_tags: list[str] = Field(default_factory=lambda: ["public_ops"])
    denied_tables: list[str] = Field(default_factory=list)
    denied_columns: dict[str, list[str]] = Field(default_factory=dict)
    row_filters: dict[str, list[str]] = Field(
        default_factory=dict,
        description="Optional column -> allowed values for row-level filtering (e.g. {'chi_nhanh': ['CN_HCM']})",
    )


class ApprovedMartSpec(BaseModel):
    """Owner-approved analytical mart view/table materialized into Gold with automatic tag inheritance."""

    mart_name: str = Field(description="Target mart table name, e.g. _dm_mart_valid_orders")
    sql: str = Field(description="Read-only SELECT SQL defining the mart over Gold tables")
    source_columns: list[tuple[str, str]] = Field(
        default_factory=list,
        description="List of (table_name, column_name) dependencies used to compute inherited sensitivity tags",
    )
    description: str = ""


class WorkspaceRBACPolicy(BaseModel):
    """Versioned Zero-Trust RBAC + Classification + Approved Marts policy for one workspace."""

    workspace_id: str
    policy_version: str = "rbac-v1"
    classifications: list[ColumnClassification] = Field(default_factory=list)
    roles: list[RolePolicy] = Field(
        default_factory=lambda: [
            RolePolicy(
                role_id="owner",
                is_owner=True,
                allowed_tags=sorted(VALID_SENSITIVITY_TAGS),
            ),
            RolePolicy(
                role_id="analyst",
                is_owner=False,
                allowed_tags=["public_ops", "financial_sensitive"],
            ),
            RolePolicy(
                role_id="operator",
                is_owner=False,
                allowed_tags=["public_ops"],
            ),
        ]
    )
    approved_marts: list[ApprovedMartSpec] = Field(default_factory=list)

    def classification_map(self) -> dict[tuple[str, str], ColumnClassification]:
        return {
            (c.table_name.lower(), c.column_name.lower()): c
            for c in self.classifications
        }

    def get_role(self, role_id: str) -> RolePolicy:
        for r in self.roles:
            if r.role_id == role_id:
                return r
        raise KeyError(f"Unknown RBAC role {role_id!r} in workspace {self.workspace_id!r}")


def suggest_unreviewed_classifications(
    silver_tables: list[SilverTableArtifact],
) -> list[ColumnClassification]:
    """Generate draft sensitivity tags marked `unreviewed` (fail-closed until owner explicitly approves)."""
    suggestions: list[ColumnClassification] = []
    for tbl in silver_tables:
        t_is_hr = bool(_HR_TBL_OR_COL_RE.search(tbl.table_name))
        for col in tbl.columns:
            if col.name.startswith("_dm_"):
                continue
            tags: list[str] = []
            if t_is_hr or _HR_TBL_OR_COL_RE.search(col.name):
                tags.append("hr_payroll")
            if _PII_COL_RE.search(col.name):
                tags.append("pii")
            if _FIN_COL_RE.search(col.name):
                tags.append("financial_sensitive")
            if not tags:
                tags.append("public_ops")
            suggestions.append(
                ColumnClassification(
                    table_name=tbl.table_name,
                    column_name=col.name,
                    tags=tags,
                    review_status="unreviewed",  # FAIL-CLOSED until owner approves!
                )
            )
    return suggestions


def is_column_allowed_for_role(
    *,
    table_name: str,
    column_name: str,
    role: RolePolicy,
    cls_map: dict[tuple[str, str], ColumnClassification],
) -> bool:
    """Zero-Trust decision: owner sees all; non-owner sees ONLY approved columns whose tags are all allowed."""
    if role.is_owner:
        return True
    tl, cl = table_name.lower(), column_name.lower()
    if tl in {t.lower() for t in role.denied_tables}:
        return False
    denied_cols = {c.lower() for c in role.denied_columns.get(table_name, [])} | {
        c.lower() for c in role.denied_columns.get(tl, [])
    }
    if cl in denied_cols:
        return False
    cls = cls_map.get((tl, cl))
    # Default-Deny: missing or unreviewed classification is ALWAYS hidden from non-owners!
    if cls is None or cls.review_status != "approved" or not cls.tags:
        return False
    allowed_set = set(role.allowed_tags)
    return all(tag in allowed_set for tag in cls.tags)


def is_mart_allowed_for_role(
    *,
    mart: ApprovedMartSpec,
    role: RolePolicy,
    cls_map: dict[tuple[str, str], ColumnClassification],
) -> bool:
    """Taint propagation: a mart is allowed ONLY if EVERY source column it derives from is allowed."""
    if role.is_owner:
        return True
    if mart.mart_name.lower() in {t.lower() for t in role.denied_tables}:
        return False
    # Fail-closed: mart without declared source_columns lineage is restricted to owner only
    if not mart.source_columns:
        return False
    return all(
        is_column_allowed_for_role(table_name=t, column_name=c, role=role, cls_map=cls_map)
        for t, c in mart.source_columns
    )


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def materialize_role_gold_databases(
    *,
    workspace_id: str,
    snapshot_id: str,
    owner_gold_duckdb_path: Path,
    rbac_policy: WorkspaceRBACPolicy,
    object_store: ObjectStore,
) -> tuple[dict[str, str], dict[str, set[str]], dict[str, dict[str, set[str]]]]:
    """Build physically isolated DuckDB files per role from owner Gold DB (applying TBAC + Approved Marts).

    Returns:
      - role_db_keys: role_id -> object_store key (`workspaces/{ws}/gold/{snap}/roles/{role_id}.duckdb`)
      - restricted_tables_by_role: role_id -> set of table/mart names that MUST NOT exist in that role DB
      - restricted_columns_by_role: role_id -> {table_name -> set of forbidden column names}
    """
    cls_map = rbac_policy.classification_map()
    role_db_keys: dict[str, str] = {}
    restricted_tables_by_role: dict[str, set[str]] = {}
    restricted_columns_by_role: dict[str, dict[str, set[str]]] = {}

    # Introspect owner Gold tables, columns, and dedup views once
    src_con = duckdb.connect(str(owner_gold_duckdb_path), read_only=True)
    try:
        all_tables = [
            str(r[0])
            for r in src_con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main' AND table_type = 'BASE TABLE' "
                "AND NOT starts_with(table_name, '_dm_')"
            ).fetchall()
        ]
        table_cols: dict[str, list[str]] = {}
        for t in all_tables:
            table_cols[t] = [
                str(r[1]) for r in src_con.execute(f"PRAGMA table_info({_quote_ident(t)})").fetchall()
            ]
        dedup_views = {
            str(r[0]).removeprefix("_dm_dedup_")
            for r in src_con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main' AND starts_with(table_name, '_dm_dedup_')"
            ).fetchall()
        }
    finally:
        src_con.close()

    with tempfile.TemporaryDirectory(prefix="dm_rbac_gold_") as td:
        tdp = Path(td)
        for role in rbac_policy.roles:
            role_path = tdp / f"{role.role_id}.duckdb"
            r_con = duckdb.connect(str(role_path))
            r_restricted_tbls: set[str] = set()
            r_restricted_cols: dict[str, set[str]] = {}
            allowed_cols_by_tbl: dict[str, list[str]] = {}
            try:
                esc_owner = str(owner_gold_duckdb_path).replace("'", "''")
                r_con.execute(f"ATTACH '{esc_owner}' AS _src (READ_ONLY);")

                # 1. Materialize ONLY allowed tables & allowed columns (with optional role-level row filters)
                for t in all_tables:
                    cols = table_cols[t]
                    allowed = [
                        c
                        for c in cols
                        if c.startswith("_dm_")
                        or is_column_allowed_for_role(
                            table_name=t, column_name=c, role=role, cls_map=cls_map
                        )
                    ]
                    biz_allowed = [c for c in allowed if not c.startswith("_dm_")]
                    denied = {c for c in cols if c not in allowed}
                    if not biz_allowed:
                        r_restricted_tbls.add(t)
                        continue
                    if denied:
                        r_restricted_cols[t] = denied
                    allowed_cols_by_tbl[t] = allowed

                    sel_cols = ", ".join(_quote_ident(c) for c in allowed)
                    where_parts: list[str] = []
                    if not role.is_owner and role.row_filters:
                        for fcol, fvals in role.row_filters.items():
                            if fcol in cols and fvals:
                                esc_vals = ", ".join(
                                    "'" + str(v).replace("'", "''") + "'" for v in fvals
                                )
                                where_parts.append(f"{_quote_ident(fcol)} IN ({esc_vals})")
                    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
                    r_con.execute(
                        f"CREATE TABLE {_quote_ident(t)} AS SELECT {sel_cols} FROM _src.{_quote_ident(t)}{where_sql};"
                    )

                    # Rebuild _dm_dedup_* view STRICTLY over allowed columns (taint propagation!)
                    if t in dedup_views:
                        dedup_cols_sql = ", ".join(_quote_ident(c) for c in biz_allowed)
                        r_con.execute(
                            f"CREATE VIEW {_quote_ident(f'_dm_dedup_{t}')} AS "
                            f"SELECT DISTINCT {dedup_cols_sql} FROM {_quote_ident(t)};"
                        )

                # 2. Materialize Approved Marts strictly when ALL source column tags are allowed (taint inheritance!)
                for mart in rbac_policy.approved_marts:
                    if not is_mart_allowed_for_role(mart=mart, role=role, cls_map=cls_map):
                        r_restricted_tbls.add(mart.mart_name)
                        continue
                    # Execute mart SQL strictly against THIS role DB (never against _src!)
                    r_con.execute(f"CREATE TABLE {_quote_ident(mart.mart_name)} AS {mart.sql};")

                # 3. Copy & strictly filter metadata tables (_dm_table_catalog, _dm_entity_index, _dm_semantic_*)
                allowed_tbl_list = list(allowed_cols_by_tbl.keys())
                r_con.execute(
                    "CREATE TABLE _dm_table_catalog AS SELECT * FROM _src._dm_table_catalog WHERE 1=0;"
                )
                r_con.execute(
                    "CREATE TABLE _dm_entity_index AS SELECT * FROM _src._dm_entity_index WHERE 1=0;"
                )
                r_con.execute(
                    "CREATE TABLE _dm_semantic_tables AS SELECT * FROM _src._dm_semantic_tables WHERE 1=0;"
                )
                r_con.execute(
                    "CREATE TABLE _dm_semantic_relationships AS SELECT * FROM _src._dm_semantic_relationships WHERE 1=0;"
                )
                r_con.execute(
                    "CREATE TABLE _dm_negative_guardrails AS SELECT * FROM _src._dm_negative_guardrails;"
                )

                for t, acols in allowed_cols_by_tbl.items():
                    col_lits = ", ".join("'" + c.replace("'", "''") + "'" for c in acols)
                    t_lit = t.replace("'", "''")
                    r_con.execute(
                        f"INSERT INTO _dm_table_catalog SELECT * FROM _src._dm_table_catalog "
                        f"WHERE table_name = '{t_lit}' AND column_name IN ({col_lits});"
                    )
                    r_con.execute(
                        f"INSERT INTO _dm_entity_index SELECT * FROM _src._dm_entity_index "
                        f"WHERE table_name = '{t_lit}' AND column_name IN ({col_lits});"
                    )
                    r_con.execute(
                        f"INSERT INTO _dm_semantic_tables SELECT * FROM _src._dm_semantic_tables "
                        f"WHERE table_name = '{t_lit}';"
                    )

                if allowed_tbl_list:
                    t_lits = ", ".join("'" + t.replace("'", "''") + "'" for t in allowed_tbl_list)
                    r_con.execute(
                        f"INSERT INTO _dm_semantic_relationships SELECT * FROM _src._dm_semantic_relationships "
                        f"WHERE from_table IN ({t_lits}) AND to_table IN ({t_lits});"
                    )

                # Store RBAC metadata stamp inside the role DB for auditability
                r_con.execute(
                    """
                    CREATE TABLE _dm_rbac_metadata (
                        workspace_id VARCHAR,
                        snapshot_id VARCHAR,
                        role_id VARCHAR,
                        policy_version VARCHAR
                    );
                    """
                )
                r_con.execute(
                    "INSERT INTO _dm_rbac_metadata VALUES (?, ?, ?, ?);",
                    [workspace_id, snapshot_id, role.role_id, rbac_policy.policy_version],
                )

                r_con.execute("DETACH _src;")
                r_con.execute("CHECKPOINT;")
            finally:
                r_con.close()

            r_key = f"workspaces/{workspace_id}/gold/{snapshot_id}/roles/{role.role_id}.duckdb"
            object_store.put_file(r_key, role_path)
            role_db_keys[role.role_id] = r_key
            restricted_tables_by_role[role.role_id] = r_restricted_tbls
            restricted_columns_by_role[role.role_id] = r_restricted_cols

    return role_db_keys, restricted_tables_by_role, restricted_columns_by_role
