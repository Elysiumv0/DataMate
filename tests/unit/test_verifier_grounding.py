"""Grounding verification for computed answers."""

from datamate.agent.guardrails.verifier import verify_candidate_response
from datamate.core.contracts.response import (
    AgentResponse,
    EvidencePayload,
    ResponseStatus,
    TypedAnswer,
)


def _sql_response(code: str, tables_used: list[str]) -> AgentResponse:
    return AgentResponse(
        trace_id="tr_test",
        workspace_id="ws_test",
        snapshot_id="snap_test",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="percent", value=1.2),
        evidence=EvidencePayload(
            engine="duckdb_sql",
            code=code,
            tables_used=tables_used,
        ),
    )


def test_verifier_rejects_constant_only_sql_evidence():
    candidate = _sql_response("SELECT ROUND(11.0 * 100 / 913, 2)", [])

    result = verify_candidate_response(candidate)

    assert result.passed is False
    assert result.violations == ["UNGROUNDED_SQL_NO_TABLE"]


def test_verifier_accepts_sql_that_reads_workspace_table():
    candidate = _sql_response(
        "SELECT ROUND(100.0 * cancelled / total, 2) FROM order_metrics",
        ["order_metrics"],
    )

    result = verify_candidate_response(candidate)

    assert result.passed is True
