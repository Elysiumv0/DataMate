"""Selective Independent Evaluator-Optimizer Gate (Anthropic Evaluator-Optimizer pattern).

Runs ONLY on high-risk queries (multi-table JOINs, relational telemetry anomalies, or
table/list/percent output contracts) so clean Tier-1 scalar queries keep 1-call fast latency.
Produces a strict 3-way verdict:
  - `pass`: candidate response is accurate and matches requested output contract.
  - `revise_output`: SQL result is accurate, only output shape/type/columns need adjustment
    (re-verified deterministically against SQL execution — zero extra SQL round-trip).
  - `revise_sql`: underlying SQL has a semantic, temporal, grain, or JOIN defect -> Optimizer retries.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Literal

from datamate.core.contracts.response import AgentResponse, ResponseStatus, TypedAnswer
from datamate.infra.llm.client import ModelClient

_JSON_BLOCK_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)

EVALUATOR_SYSTEM_PROMPT = """Bạn là Independent Evaluator (Bộ kiểm duyệt độc lập) cho hệ thống phân tích dữ liệu DataMate.
Nhiệm vụ của bạn là soi xét ĐỘC LẬP câu trả lời ứng viên dựa trên: Câu hỏi gốc, `as_of_date`, SQL đã chạy, Kết quả SQL thô, và Relational Telemetry.

KIỂM TRA 3 TIÊU CHÍ BẮT BUỘC:
1. **Logic & Quan hệ SQL:**
   - Đối chiếu `workspace_schema_summary`: liệu trong workspace còn bảng liên quan (sổ giao dịch/phát sinh/thanh toán/tồn kho, bảng chi tiết, bảng điều chỉnh) hoặc giá trị trạng thái nào bị SQL bỏ sót dẫn đến sai lệch nghiệp vụ không?
   - Mọi bảng giao dịch trong câu hỏi theo mốc thời gian / công nợ đều đã được chặn ngày <= cutoff chưa?
   - Có JOIN bị fan-out (telemetry báo amplification > 1.05x) hoặc lọc trả hàng ở cấp dòng bỏ sót đơn hỗn hợp không?
   - Câu hỏi hỏi "mỗi loại bao nhiêu" / so sánh nhiều nhóm nhưng SQL lại cộng gộp thành 1 số duy nhất không?
   - Công thức giá/đơn vị có khớp `verified_formulas` của bảng không?
2. **Chất lượng thực thể & xếp hạng:**
   - Top-K khách hàng/sản phẩm có bị `Khách lẻ` / `NULL` lọt lên top hoặc bị tách đôi do hoa/thường không?
3. **Khớp chính xác kiểu & hình dạng đầu ra (Output Contract):**
   - Hỏi "Top N ... là ai?" hoặc "Liệt kê doanh thu 3 tháng..." -> PHẢI là `list` (mảng 1 chiều giá trị), KHÔNG bọc thành `table` nhiều cột.
   - Hỏi "Top N khách nợ kèm số tiền" -> PHẢI là `table` ĐÚNG 2 cột được hỏi (`["khach_hang", "so_tien_no"]`), KHÔNG tự thêm cột thừa như `Mã KH`, `Hạng`, `STT` nếu câu hỏi không yêu cầu.
   - Giá trị trả về PHẢI khớp tuyệt đối với kết quả SQL đã chạy (tuyệt đối không bịa số).

TRẢ VỀ DUY NHẤT 1 JSON OBJECT thuộc 1 trong 3 dạng:
1) Đạt mọi tiêu chí:
   {"verdict": "pass"}
2) Số liệu SQL đã ĐÚNG, chỉ cần chỉnh kiểu/hình dạng/bỏ cột thừa:
   {"verdict": "revise_output", "reason": "...", "corrected_answer": {"value_type": "...", "value": ..., "unit": null}}
3) SQL sai logic/thiếu điều kiện/fan-out/sai mốc ngày, cần viết lại SQL:
   {"verdict": "revise_sql", "feedback": "Chỉ rõ lỗi cụ thể và cách sửa SQL."}
"""


@dataclass
class EvaluationDecision:
    verdict: Literal["pass", "revise_output", "revise_sql"]
    reason: str = ""
    corrected_answer: TypedAnswer | None = None
    tokens_in: int = 0
    tokens_out: int = 0


def should_invoke_evaluator(
    *,
    candidate: AgentResponse,
    tables_used: list[str],
    last_telemetry: dict[str, Any] | None,
    had_repairs: bool,
) -> bool:
    """Trigger Tier-2 Evaluator selectively on high-risk queries (never slows down clean 1-table scalars)."""
    if candidate.status != ResponseStatus.ANSWERED:
        return False
    has_telemetry_anomalies = bool(last_telemetry and last_telemetry.get("anomalies"))
    # Pure CodeAct AnalyticalReports (python_sandbox) are already audited deterministically by the
    # Claim-Level Verifier across the entire evidence_trail; skip the SQL Evaluator unless telemetry flagged an anomaly.
    if (
        candidate.analysis is not None
        and (candidate.evidence is None or candidate.evidence.engine == "python_sandbox")
    ):
        return has_telemetry_anomalies
    if candidate.answer is None:
        return False
    if has_telemetry_anomalies:
        return True
    if len(tables_used) >= 2:
        return True
    if candidate.answer.value_type in ("table", "list", "percent"):
        return True
    if had_repairs:
        return True
    return False


def _parse_json(text: str | None) -> dict[str, Any] | None:
    if not text:
        return None
    m = _JSON_BLOCK_RE.search(text)
    cand = m.group(1) if m else text.strip()
    try:
        obj = json.loads(cand)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        s, e = cand.find("{"), cand.rfind("}")
        if s != -1 and e > s:
            try:
                obj = json.loads(cand[s : e + 1])
                return obj if isinstance(obj, dict) else None
            except json.JSONDecodeError:
                return None
    return None


def evaluate_candidate_answer(
    *,
    model: ModelClient,
    question: str,
    as_of_date: str,
    candidate: AgentResponse,
    last_sql_result: dict[str, Any] | None,
    last_telemetry: dict[str, Any] | None,
    verified_formulas_hint: str = "",
    schema_summary: str = "",
) -> EvaluationDecision:
    """Run an isolated Independent Evaluator pass over Question + Schema + SQL + Raw Result + Telemetry + Candidate."""
    sql_code = candidate.evidence.code if candidate.evidence else ""
    raw_preview = {
        "columns": (last_sql_result or {}).get("columns", []),
        "rows": ((last_sql_result or {}).get("rows") or [])[:20],
        "total_rows": (last_sql_result or {}).get("total_rows"),
    }
    user_payload = {
        "question": question,
        "as_of_date": as_of_date,
        "executed_sql": sql_code,
        "sql_result_preview": raw_preview,
        "relational_telemetry": last_telemetry or {},
        "candidate_answer": candidate.answer.model_dump() if candidate.answer else None,
    }
    if schema_summary:
        user_payload["workspace_schema_summary"] = schema_summary[:5500]
    if len(candidate.evidence_trail) > 1:
        user_payload["evidence_trail_summary"] = [
            {
                "evidence_id": ev.evidence_id,
                "engine": ev.engine,
                "tables_used": ev.tables_used,
                "code_preview": (ev.code or "")[:600],
            }
            for ev in candidate.evidence_trail[-6:]
        ]
    if verified_formulas_hint:
        user_payload["verified_formulas_hint"] = verified_formulas_hint

    turn = model.chat(
        [
            {"role": "system", "content": EVALUATOR_SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ],
        tools=None,
        temperature=0.0,
        max_tokens=1536,
        enable_thinking=True,
    )
    parsed = _parse_json(turn.content) or {}
    verdict = str(parsed.get("verdict") or "pass").strip().lower()

    if verdict == "revise_output" and isinstance(parsed.get("corrected_answer"), dict):
        ca = parsed["corrected_answer"]
        if "value_type" in ca and "value" in ca:
            return EvaluationDecision(
                verdict="revise_output",
                reason=str(parsed.get("reason") or "Output contract adjusted by Evaluator"),
                corrected_answer=TypedAnswer(
                    value_type=str(ca["value_type"]),
                    value=ca["value"],
                    unit=ca.get("unit"),
                    formatted=ca.get("formatted"),
                ),
                tokens_in=turn.tokens_in,
                tokens_out=turn.tokens_out,
            )
    if verdict == "revise_sql":
        fb = str(parsed.get("feedback") or parsed.get("reason") or "").strip()
        if fb:
            return EvaluationDecision(
                verdict="revise_sql",
                reason=fb,
                tokens_in=turn.tokens_in,
                tokens_out=turn.tokens_out,
            )

    return EvaluationDecision(
        verdict="pass",
        tokens_in=turn.tokens_in,
        tokens_out=turn.tokens_out,
    )
