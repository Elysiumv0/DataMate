"""Pha 5 E2E Tests: Stateful CodeAct (`pandas`/`numpy`), AnalyticalReport, Claim-Level Verifier & Security."""

from __future__ import annotations

import json
from pathlib import Path

from datamate.agent.guardrails.verifier import verify_analytical_report
from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.agent.tools.sandbox import execute_python_sandbox
from datamate.core.config import DataMateConfig
from datamate.core.contracts.response import (
    ActionRecommendation,
    AnalyticalFinding,
    AnalyticalReport,
    ChartSpec,
    EvidenceItem,
    MetricClaim,
    ResponseStatus,
)
from datamate.core.contracts.security import Principal
from datamate.infra.llm.client import ModelTurn, ToolCall
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import ColumnClassification, RolePolicy, WorkspaceRBACPolicy


class _ScriptedClient:
    def __init__(self, turns: list[ModelTurn]) -> None:
        self.model_id = "scripted-codeact"
        self._turns = list(turns)

    def chat(self, messages, tools=None, **kwargs) -> ModelTurn:
        if not self._turns:
            return ModelTurn(content='{"verdict": "pass"}', tokens_in=20, tokens_out=10)
        return self._turns.pop(0)


def _setup_shop(tmp_path: Path) -> tuple[IngestPipeline, object]:
    pipe = IngestPipeline(DataMateConfig(data_root=tmp_path / ".datamate"))
    csv_p = tmp_path / "ban_hang.csv"
    csv_p.write_text(
        "\n".join(
            [
                "ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,gia_von",
                "DH01,2026-01-05,CN_HN,Ca phe sua,10,500000,200000",
                "DH02,2026-01-12,CN_HN,Tra dao,10,400000,150000",
                "DH03,2026-01-20,CN_HCM,Ca phe sua,10,500000,200000",
                "DH04,2026-02-05,CN_HN,Ca phe sua,4,200000,80000",
                "DH05,2026-02-12,CN_HN,Tra dao,9,360000,135000",
                "DH06,2026-02-20,CN_HCM,Ca phe sua,10,500000,200000",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    policy = WorkspaceRBACPolicy(
        workspace_id="ws_ca",
        policy_version="rbac-v1",
        classifications=[
            ColumnClassification(table_name="ban_hang", column_name="ma_don", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="ngay", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="chi_nhanh", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="san_pham", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="so_luong", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="doanh_thu", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="gia_von", tags=["financial_margin"], review_status="approved"),
        ],
        roles=[
            RolePolicy(role_id="owner", is_owner=True),
            RolePolicy(role_id="operator", allowed_tags=["public_ops"]),
        ],
    )
    snap, _ = pipe.ingest_files(workspace_id="ws_ca", input_files=[("ban_hang.csv", csv_p)], rbac_policy=policy)
    return pipe, snap


# ---------------------------------------------------------------------------
# 1. Stateful pandas/numpy CodeAct Sandbox + Zero-Trust I/O & RLS Guards
# ---------------------------------------------------------------------------
def test_stateful_codeact_sandbox_pandas_numpy_charts_and_security(tmp_path: Path) -> None:
    pipe, snap = _setup_shop(tmp_path)
    op_db = pipe.object_store.resolve_path(snap.role_duckdb_keys["operator"])
    state_dir = tmp_path / "scratch_state"

    # Step 1: pandas/numpy driver computation + save_df + STATE + CHARTS
    code1 = """
df = query_df("SELECT CAST(ngay AS VARCHAR) AS ngay, chi_nhanh, san_pham, doanh_thu FROM ban_hang")
df["thang"] = df["ngay"].str.slice(0, 7)
piv = df.pivot_table(index="san_pham", columns="thang", values="doanh_thu", aggfunc="sum", fill_value=0)
piv["delta"] = piv["2026-02"] - piv["2026-01"]
piv = piv.reset_index().sort_values("delta")
save_df("drivers", piv)
STATE["worst_item"] = str(piv.iloc[0]["san_pham"])
CHARTS = [{
    "chart_type": "waterfall",
    "title": "Bien dong doanh thu theo san pham",
    "x_key": "san_pham",
    "y_key": "delta",
    "data": piv[["san_pham", "delta"]].to_dict(orient="records"),
}]
RESULT = {
    "jan_rev": float(np.sum(piv["2026-01"])),
    "feb_rev": float(np.sum(piv["2026-02"])),
    "worst_delta": float(piv.iloc[0]["delta"]),
}
"""
    r1 = execute_python_sandbox(op_db, code1, as_of_date="2026-02-28", state_dir=state_dir)
    assert r1.ok, r1.error
    assert r1.result_value["jan_rev"] == 1400000.0
    assert r1.result_value["feb_rev"] == 1060000.0
    assert r1.result_value["worst_delta"] == -300000.0
    assert len(r1.charts) == 1 and r1.charts[0]["chart_type"] == "waterfall"
    assert "df:drivers" in r1.saved_vars and "worst_item" in r1.saved_vars

    # Step 2: Stateful follow-up reads persisted DataFrame + STATE without re-querying!
    code2 = """
drv = load_df("drivers")
item = STATE["worst_item"]
RESULT = {"item": item, "row_count": int(len(drv)), "delta": float(drv.loc[drv["san_pham"] == item, "delta"].iloc[0])}
"""
    r2 = execute_python_sandbox(op_db, code2, as_of_date="2026-02-28", state_dir=state_dir)
    assert r2.ok, r2.error
    assert r2.result_value == {"item": "Ca phe sua", "row_count": 2, "delta": -300000.0}

    # Security 1: pandas/numpy file I/O escapes blocked by static AST!
    for evil in [
        "df = pd.read_parquet('/tmp/secret.parquet')",
        "df = query_df('SELECT 1'); df.to_csv('out.csv')",
        "x = np.load('/tmp/x.npy')",
        "open('/etc/passwd')",
    ]:
        r_bad = execute_python_sandbox(op_db, evil, as_of_date="2026-02-28")
        assert not r_bad.ok

    # Security 2: RLS inside CodeAct sandbox restricts operator strictly to CN_HN (and hides gia_von)!
    r_rls = execute_python_sandbox(
        op_db,
        'df = query_df("SELECT SUM(doanh_thu) AS dt FROM ban_hang"); RESULT = float(df["dt"].iloc[0])',
        as_of_date="2026-02-28",
        row_filters={"chi_nhanh": ["CN_HN"]},
    )
    assert r_rls.ok and r_rls.result_value == 1460000.0  # CN_HN only (excludes CN_HCM's 1,000,000!)
    r_cost = execute_python_sandbox(
        op_db,
        'df = query_df("SELECT SUM(gia_von) FROM ban_hang"); RESULT = 1',
        as_of_date="2026-02-28",
    )
    assert not r_cost.ok


# ---------------------------------------------------------------------------
# 2. Multi-Step ReAct Investigation -> Grounded AnalyticalReport + Claim Verifier Self-Repair
# ---------------------------------------------------------------------------
def test_multistep_codeact_investigation_and_claim_level_verifier(tmp_path: Path) -> None:
    pipe, _ = _setup_shop(tmp_path)
    operator = Principal(
        user_id="u_op",
        workspace_id="ws_ca",
        role_id="operator",
        is_owner=False,
        allowed_tags=["public_ops"],
        ui_can_view_sql=False,
        allow_python_sandbox=True,
    )

    model = _ScriptedClient(
        [
            # ReAct Step 1: Broad scan with pandas -> saves drivers DataFrame (ev_1)
            ModelTurn(
                tool_calls=[
                    ToolCall(
                        id="c1",
                        name="run_python_sandbox",
                        arguments={
                            "code": (
                                'df = query_df("SELECT CAST(ngay AS VARCHAR) AS ngay, san_pham, doanh_thu FROM ban_hang")\n'
                                'df["m"] = df["ngay"].str.slice(0, 7)\n'
                                'g = df.groupby("m")["doanh_thu"].sum()\n'
                                'save_df("sales", df)\n'
                                'pct = round((g["2026-02"] - g["2026-01"]) * 100.0 / g["2026-01"], 2)\n'
                                'RESULT = {"jan": float(g["2026-01"]), "feb": float(g["2026-02"]), "pct_change": float(pct)}\n'
                            )
                        },
                    )
                ],
                tokens_in=150,
                tokens_out=60,
            ),
            # ReAct Step 2: Drill-down using saved DataFrame from Step 1 (ev_2)
            ModelTurn(
                tool_calls=[
                    ToolCall(
                        id="c2",
                        name="run_python_sandbox",
                        arguments={
                            "code": (
                                'df = load_df("sales")\n'
                                'piv = df.pivot_table(index="san_pham", columns="m", values="doanh_thu", aggfunc="sum", fill_value=0)\n'
                                'piv["delta"] = piv["2026-02"] - piv["2026-01"]\n'
                                'RESULT = piv["delta"].to_dict()\n'
                            )
                        },
                    )
                ],
                tokens_in=180,
                tokens_out=60,
            ),
            # Attempt 1: Hallucinates metric -99.9% and fake evidence_id `ev_99` -> Claim Verifier MUST REJECT!
            ModelTurn(
                content=json.dumps(
                    {
                        "status": "answered",
                        "analysis": {
                            "executive_summary": "Doanh thu giảm mạnh",
                            "findings": [
                                {
                                    "title": "Tụt giảm",
                                    "detail": "Giảm 99.9%",
                                    "impact": "negative",
                                    "metrics": [{"label": "Giảm", "value": -99.9, "unit": "%"}],
                                    "evidence_ids": ["ev_99"],
                                }
                            ],
                        },
                    }
                ),
                tokens_in=200,
                tokens_out=80,
            ),
            # Attempt 2 (Self-Repair): Grounded AnalyticalReport matching ev_1 & ev_2!
            ModelTurn(
                content=json.dumps(
                    {
                        "status": "answered",
                        "analysis": {
                            "executive_summary": "Doanh thu tháng 2/2026 giảm 24.29% so với tháng 1, chủ yếu do Cà phê sữa giảm 300,000 VND.",
                            "hypotheses": [
                                {
                                    "id": "H1",
                                    "statement": "Sụt giảm tập trung ở một sản phẩm chủ lực",
                                    "verdict": "confirmed",
                                    "evidence_ids": ["ev_1", "ev_2"],
                                }
                            ],
                            "findings": [
                                {
                                    "title": "Tổng doanh thu giảm 24.29%",
                                    "detail": "Từ 1,400,000 VND tháng 1 xuống 1,060,000 VND tháng 2.",
                                    "impact": "negative",
                                    "metrics": [{"label": "Tăng trưởng", "value": -24.29, "unit": "%"}],
                                    "evidence_ids": ["ev_1"],
                                },
                                {
                                    "title": "Cà phê sữa kéo giảm mạnh nhất",
                                    "detail": "Giảm 300,000 VND (chiếm phần lớn mức giảm).",
                                    "impact": "negative",
                                    "metrics": [{"label": "Chênh lệch Cà phê sữa", "value": -300000, "unit": "VND"}],
                                    "evidence_ids": ["ev_2"],
                                },
                            ],
                            "charts": [
                                {
                                    "chart_type": "waterfall",
                                    "title": "Đóng góp biến động theo sản phẩm",
                                    "x_key": "san_pham",
                                    "y_key": "delta",
                                    "data": [
                                        {"san_pham": "Ca phe sua", "delta": -300000},
                                        {"san_pham": "Tra dao", "delta": -40000},
                                    ],
                                    "evidence_id": "ev_2",
                                }
                            ],
                            "recommendations": [
                                {
                                    "priority": "high",
                                    "action": "Kiểm tra lại chất lượng/nguồn cung Cà phê sữa tại CN_HN.",
                                    "linked_findings": [1],
                                }
                            ],
                            "data_limitations": ["Không có quyền xem giá vốn theo phân quyền operator."],
                        },
                    }
                ),
                tokens_in=220,
                tokens_out=150,
            ),
        ]
    )

    agent = DataMateAgent(
        model_client=model,
        config=AgentConfig(enable_evaluator_optimizer=False),
    )
    resp, trace = agent.answer_for_workspace(
        principal=operator,
        question="Tại sao doanh thu tháng 2 giảm mạnh so với tháng 1?",
        as_of_date="2026-02-28",
        catalog_store=pipe.catalog_store,
        object_store=pipe.object_store,
    )
    assert resp.status == ResponseStatus.ANSWERED
    assert resp.analysis is not None
    assert len(resp.analysis.findings) == 2
    assert len(resp.analysis.charts) == 1
    assert len(resp.evidence_trail) == 2
    # UI SQL redaction MUST redact code in BOTH `evidence` AND `evidence_trail`!
    assert resp.evidence.code == "[REDACTED_BY_ROLE_POLICY]"
    assert all(ev.code == "[REDACTED_BY_ROLE_POLICY]" for ev in resp.evidence_trail)
    # Verifier rejected Attempt 1 and triggered self-repair!
    assert any(s.name == "verifier:check" and s.status == "error" for s in trace.spans)


def test_claim_level_verifier_blocks_fake_chart_and_unlinked_recommendation() -> None:
    trail = [
        EvidenceItem(
            evidence_id="ev_1",
            engine="python_sandbox",
            code="RESULT = {'rev': 500000}",
            observed_numbers=[500000.0, -12.5],
        )
    ]
    bad_report = AnalyticalReport(
        executive_summary="Tóm tắt",
        findings=[
            AnalyticalFinding(
                title="Doanh thu",
                detail="500k",
                metrics=[MetricClaim(label="rev", value=500000)],
                evidence_ids=["ev_1"],
            )
        ],
        charts=[
            ChartSpec(
                chart_type="bar",
                title="Biểu đồ giả",
                x_key="x",
                y_key="y",
                data=[{"x": "A", "y": 888888}],  # Hallucinated chart point!
                evidence_id="ev_1",
            )
        ],
        recommendations=[
            ActionRecommendation(priority="high", action="Chạy ads", linked_findings=[])  # Unlinked!
        ],
    )
    v = verify_analytical_report(bad_report, trail)
    assert any("UNGROUNDED_CHART_VALUE" in x for x in v)
    assert any("UNLINKED_RECOMMENDATION" in x for x in v)


def test_python_sandbox_allowlisted_imports_work_and_io_blocked(tmp_path: Path) -> None:
    pipe, snap = _setup_shop(tmp_path)
    owner_db = pipe.object_store.resolve_path(snap.role_duckdb_keys["owner"])
    ok_res = execute_python_sandbox(
        owner_db,
        (
            "import pandas as pd\n"
            "import numpy as np\n"
            "from datetime import date\n"
            "df = query_df('SELECT COUNT(*) AS n FROM ban_hang')\n"
            "RESULT = {'n': int(np.sum(df['n'].values)), 'd': date(2026, 1, 1).isoformat()}\n"
        ),
        as_of_date="2026-02-28",
    )
    assert ok_res.ok, ok_res.error
    assert ok_res.result_value["n"] > 0
    assert ok_res.result_value["d"] == "2026-01-01"

    bad_res = execute_python_sandbox(
        owner_db,
        "import pandas.io.parquet as pio\nRESULT = str(pio)\n",
        as_of_date="2026-02-28",
    )
    assert not bad_res.ok
    assert "blocked" in (bad_res.error or "").lower()
