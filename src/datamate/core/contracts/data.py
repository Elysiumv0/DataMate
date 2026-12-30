"""Typed Pydantic data contracts for the Medallion DE pipeline (Bronze -> Silver -> DQ -> Gold)."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class PipelineState(str, Enum):
    UPLOADED = "UPLOADED"
    VALIDATING = "VALIDATING"
    BRONZE_STORED = "BRONZE_STORED"
    SILVER_PARSED = "SILVER_PARSED"
    DQ_CHECKED = "DQ_CHECKED"
    GOLD_MATERIALIZED = "GOLD_MATERIALIZED"
    READY = "READY"
    FAILED = "FAILED"


class BronzeFileAsset(BaseModel):
    """Immutable raw file stored in Bronze tier."""

    original_filename: str
    extension: str
    size_bytes: int
    sha256: str
    object_key: str
    source_kind: str = Field(description="csv | xlsx | sqlite | doc")


class ColumnProfile(BaseModel):
    """Statistical & semantic profile for a single Silver column (zero PII leaked to logs)."""

    name: str
    original_name: str
    inferred_type: str = Field(description="integer | float | date | timestamp | boolean | string")
    non_null_count: int
    null_count: int
    null_ratio: float
    distinct_count: int
    parse_error_count: int = 0
    parse_error_ratio: float = 0.0
    min_value: str | None = None
    max_value: str | None = None
    top_categories: list[str] = Field(
        default_factory=list,
        description="Low-cardinality enum values (e.g., order status/channel/unit) for semantic grounding",
    )
    forward_filled_cells: int = 0
    is_empty_column: bool = False


class RowConservation(BaseModel):
    """Big-Tech row accounting contract: bronze_rows == silver + header + blank + subtotal + quarantine."""

    bronze_raw_rows: int
    header_and_preamble_rows: int
    blank_rows_dropped: int
    subtotal_rows_dropped: int
    quarantined_rows: int
    silver_valid_rows: int
    conserved: bool


class SilverTableArtifact(BaseModel):
    """Cleaned, typed Parquet artifact in Silver tier with full lineage."""

    table_name: str
    source_files: list[str]
    source_sheets_or_tables: list[str]
    coalesced_from_parts: bool = False
    parquet_object_key: str
    quarantine_object_key: str | None = None
    row_count: int
    quarantine_count: int
    column_count: int
    schema_hash: str
    columns: list[ColumnProfile]
    row_conservation: RowConservation
    date_coverage_min: str | None = None
    date_coverage_max: str | None = None


class DQAlert(BaseModel):
    severity: str = Field(description="info | warning | error")
    code: str
    table_name: str | None = None
    column_name: str | None = None
    message: str
    metrics: dict[str, Any] = Field(default_factory=dict)


class SchemaDriftEvent(BaseModel):
    table_name: str
    drift_type: str = Field(description="table_added | table_removed | column_added | column_removed | type_changed")
    details: str


class DQReport(BaseModel):
    """Automated Data Quality & Schema Drift report per snapshot."""

    snapshot_id: str
    workspace_id: str
    overall_status: str = Field(description="pass | warn | fail")
    total_tables: int
    total_silver_rows: int
    total_quarantined_rows: int
    quarantine_ratio: float
    all_rows_conserved: bool
    alerts: list[DQAlert] = Field(default_factory=list)
    schema_drift: list[SchemaDriftEvent] = Field(default_factory=list)


class SemanticTableSpec(BaseModel):
    """Gold semantic description of a table: role, grain, PK candidates, and duplicate audit."""

    table_name: str
    table_role: str
    grain: str
    row_count: int
    primary_key_candidates: list[list[str]] = Field(default_factory=list)
    order_key_column: str | None = None
    avg_rows_per_order: float | None = None
    exact_duplicate_rows: int = 0
    duplicate_policy: str = Field(
        default="keep_all",
        description="dedup_within_order | keep_all",
    )
    date_columns: list[str] = Field(default_factory=list)
    measure_columns: list[str] = Field(default_factory=list)
    order_level_columns: list[str] = Field(
        default_factory=list,
        description="Numeric columns repeated identically on every line of multi-line orders (DO NOT SUM directly over lines)",
    )
    line_level_columns: list[str] = Field(
        default_factory=list,
        description="Numeric columns that vary across lines within an order (safe to SUM directly)",
    )
    dimension_columns: list[str] = Field(default_factory=list)
    date_coverage_min: str | None = None
    date_coverage_max: str | None = None


class SemanticRelationship(BaseModel):
    """Empirically verified cross-table join relationship with cardinality & fan-out risk."""

    from_table: str
    from_column: str
    to_table: str
    to_column: str
    key_family: str
    cardinality: str = Field(description="many_to_one | one_to_one | one_to_many | many_to_many")
    overlap_ratio: float
    matched_distinct_values: int
    fanout_risk: bool
    join_warning: str | None = None


class NegativeGuardrail(BaseModel):
    """Data-driven capability gap telling the Agent what MUST be refused as missing_data."""

    code: str
    domain: str
    reason: str


class WorkspaceSemanticModel(BaseModel):
    """Wren-MDL / Snowflake-style semantic layer draft for a workspace snapshot."""

    version: str = "mdl-v0.1"
    workspace_id: str
    snapshot_id: str
    status: str = Field(default="draft_inferred", description="draft_inferred | approved")
    workspace_date_min: str | None = None
    workspace_date_max: str | None = None
    tables: list[SemanticTableSpec] = Field(default_factory=list)
    relationships: list[SemanticRelationship] = Field(default_factory=list)
    negative_guardrails: list[NegativeGuardrail] = Field(default_factory=list)


class SnapshotManifest(BaseModel):
    """Immutable manifest linking Bronze -> Silver -> Gold for end-to-end lineage."""

    snapshot_id: str
    workspace_id: str
    idempotency_key: str
    parser_version: str
    trace_id: str
    created_at: str
    bronze_files: list[BronzeFileAsset]
    silver_tables: list[SilverTableArtifact]
    gold_duckdb_key: str
    role_duckdb_keys: dict[str, str] = Field(
        default_factory=dict,
        description="Physically isolated per-role Gold DuckDB keys (role_id -> object_store key)",
    )
    rbac_policy_version: str | None = None
    ingest_mode: str = Field(default="full_replace", description="full_replace | row_upsert | order_group_replace")
    reconciliation_passed: bool = True
    semantic_model_key: str | None = None
    entity_index_count: int
    relationship_count: int = 0
    negative_guardrail_count: int = 0
    readme_object_key: str | None = None
    schema_hash: str
    elapsed_seconds: float
    reused_from_idempotency: bool = False
