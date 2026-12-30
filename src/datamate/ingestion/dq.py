"""Automated Data Quality checks and Schema Drift detection."""

from __future__ import annotations

from typing import Any

from datamate.core.config import IngestLimits
from datamate.core.contracts.data import (
    DQAlert,
    DQReport,
    SchemaDriftEvent,
    SilverTableArtifact,
)


def detect_schema_drift(
    current_tables: list[SilverTableArtifact],
    previous_manifest: dict[str, Any] | None,
) -> list[SchemaDriftEvent]:
    """Compare current Silver schema against the workspace's previous snapshot."""
    if not previous_manifest:
        return []

    prev_tables = {
        t["table_name"]: {c["name"]: c["inferred_type"] for c in t.get("columns", [])}
        for t in previous_manifest.get("silver_tables", [])
    }
    curr_tables = {
        t.table_name: {c.name: c.inferred_type for c in t.columns}
        for t in current_tables
    }

    events: list[SchemaDriftEvent] = []
    for tname in sorted(set(curr_tables) - set(prev_tables)):
        events.append(
            SchemaDriftEvent(
                table_name=tname,
                drift_type="table_added",
                details=f"New table '{tname}' appeared with {len(curr_tables[tname])} columns",
            )
        )
    for tname in sorted(set(prev_tables) - set(curr_tables)):
        events.append(
            SchemaDriftEvent(
                table_name=tname,
                drift_type="table_removed",
                details=f"Previously existing table '{tname}' is missing in new upload",
            )
        )
    for tname in sorted(set(curr_tables) & set(prev_tables)):
        pcols = prev_tables[tname]
        ccols = curr_tables[tname]
        for col in sorted(set(ccols) - set(pcols)):
            events.append(
                SchemaDriftEvent(
                    table_name=tname,
                    drift_type="column_added",
                    details=f"Column '{col}' ({ccols[col]}) added to '{tname}'",
                )
            )
        for col in sorted(set(pcols) - set(ccols)):
            events.append(
                SchemaDriftEvent(
                    table_name=tname,
                    drift_type="column_removed",
                    details=f"Column '{col}' removed from '{tname}'",
                )
            )
        for col in sorted(set(ccols) & set(pcols)):
            if ccols[col] != pcols[col]:
                events.append(
                    SchemaDriftEvent(
                        table_name=tname,
                        drift_type="type_changed",
                        details=f"Column '{tname}.{col}' type changed: {pcols[col]} -> {ccols[col]}",
                    )
                )
    return events


def evaluate_dq(
    *,
    snapshot_id: str,
    workspace_id: str,
    silver_tables: list[SilverTableArtifact],
    limits: IngestLimits,
    previous_manifest: dict[str, Any] | None = None,
) -> DQReport:
    """Run automated DQ gates: row conservation, quarantine ratio, parse errors, empty cols, schema drift."""
    alerts: list[DQAlert] = []
    total_silver = sum(t.row_count for t in silver_tables)
    total_quarantine = sum(t.quarantine_count for t in silver_tables)
    denom = total_silver + total_quarantine
    q_ratio = round(total_quarantine / max(1, denom), 6)
    all_conserved = all(t.row_conservation.conserved for t in silver_tables)

    if not silver_tables:
        alerts.append(
            DQAlert(
                severity="error",
                code="NO_TABLES_INGESTED",
                message="No tabular datasets were produced from the uploaded files.",
            )
        )

    for tbl in silver_tables:
        if not tbl.row_conservation.conserved:
            alerts.append(
                DQAlert(
                    severity="error",
                    code="ROW_CONSERVATION_VIOLATION",
                    table_name=tbl.table_name,
                    message=f"Row accounting mismatch in table '{tbl.table_name}'.",
                    metrics=tbl.row_conservation.model_dump(),
                )
            )
        tbl_denom = tbl.row_count + tbl.quarantine_count
        tbl_q_ratio = tbl.quarantine_count / max(1, tbl_denom)
        if tbl_q_ratio > limits.quarantine_alert_ratio:
            alerts.append(
                DQAlert(
                    severity="warning",
                    code="HIGH_QUARANTINE_RATIO",
                    table_name=tbl.table_name,
                    message=(
                        f"Table '{tbl.table_name}' quarantined {tbl.quarantine_count}/{tbl_denom} "
                        f"rows ({tbl_q_ratio:.2%})."
                    ),
                    metrics={"quarantined": tbl.quarantine_count, "ratio": round(tbl_q_ratio, 4)},
                )
            )

        empty_cols = [c.name for c in tbl.columns if c.is_empty_column]
        if empty_cols:
            alerts.append(
                DQAlert(
                    severity="info",
                    code="EMPTY_COLUMNS_DETECTED",
                    table_name=tbl.table_name,
                    message=f"Table '{tbl.table_name}' contains {len(empty_cols)} completely empty column(s).",
                    metrics={"columns": empty_cols[:20]},
                )
            )

        ffilled = {c.name: c.forward_filled_cells for c in tbl.columns if c.forward_filled_cells > 0}
        if ffilled:
            alerts.append(
                DQAlert(
                    severity="info",
                    code="GROUPED_ROWS_FORWARD_FILLED",
                    table_name=tbl.table_name,
                    message=f"Forward-filled grouped continuation rows in '{tbl.table_name}'.",
                    metrics={"filled_cells_by_column": ffilled},
                )
            )

        for col in tbl.columns:
            if col.parse_error_ratio > limits.parse_error_alert_ratio:
                alerts.append(
                    DQAlert(
                        severity="warning",
                        code="COLUMN_PARSE_ERROR_SPIKE",
                        table_name=tbl.table_name,
                        column_name=col.name,
                        message=(
                            f"Column '{tbl.table_name}.{col.name}' ({col.inferred_type}) had "
                            f"{col.parse_error_count} parse errors ({col.parse_error_ratio:.2%})."
                        ),
                        metrics={"parse_error_count": col.parse_error_count, "ratio": col.parse_error_ratio},
                    )
                )

    drift_events = detect_schema_drift(silver_tables, previous_manifest)
    for ev in drift_events:
        sev = "warning" if ev.drift_type in ("table_removed", "column_removed", "type_changed") else "info"
        alerts.append(
            DQAlert(
                severity=sev,
                code=f"SCHEMA_DRIFT_{ev.drift_type.upper()}",
                table_name=ev.table_name,
                message=ev.details,
            )
        )

    if any(a.severity == "error" for a in alerts):
        status = "fail"
    elif any(a.severity == "warning" for a in alerts):
        status = "warn"
    else:
        status = "pass"

    return DQReport(
        snapshot_id=snapshot_id,
        workspace_id=workspace_id,
        overall_status=status,
        total_tables=len(silver_tables),
        total_silver_rows=total_silver,
        total_quarantined_rows=total_quarantine,
        quarantine_ratio=q_ratio,
        all_rows_conserved=all_conserved,
        alerts=alerts,
        schema_drift=drift_events,
    )
