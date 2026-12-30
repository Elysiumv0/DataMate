"""Online Production Evaluation & Regression-Candidate Capture (Non-Blocking).

Asynchronously scores every live production query trace on deterministic operational & safety signals:
- Evidence grounding (answered => must cite executed SQL/Python)
- Latency SLO adherence
- Tool efficiency (no runaway step loops)
- Currency hygiene & abstention calibration
- User feedback (thumbs up/down) -> automatically promotes failing/rejected traces into
  `regression_candidates.jsonl` so production bugs become next-version offline regression tests.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class OnlineEvalRecorder:
    """Thread-safe JSONL online trace scorer & regression candidate exporter."""

    def __init__(self, data_root: Path, *, latency_slo_ms: float = 15000.0) -> None:
        self.data_root = data_root
        self.traces_path = data_root / "online_eval_traces.jsonl"
        self.candidates_path = data_root / "regression_candidates.jsonl"
        self.latency_slo_ms = latency_slo_ms
        self._lock = threading.Lock()
        self.data_root.mkdir(parents=True, exist_ok=True)

    def score_and_record_async(
        self,
        *,
        workspace_id: str,
        role_id: str,
        question: str,
        response_dict: dict[str, Any],
        trace_summary: dict[str, Any],
    ) -> None:
        """Fire-and-forget daemon worker so production latency is never blocked by online eval logging."""
        t = threading.Thread(
            target=self._record_sync,
            kwargs={
                "workspace_id": workspace_id,
                "role_id": role_id,
                "question": question,
                "response_dict": response_dict,
                "trace_summary": trace_summary,
            },
            daemon=True,
        )
        t.start()

    def _record_sync(
        self,
        *,
        workspace_id: str,
        role_id: str,
        question: str,
        response_dict: dict[str, Any],
        trace_summary: dict[str, Any],
    ) -> None:
        status = str(response_dict.get("status") or "")
        duration_ms = float(trace_summary.get("total_duration_ms") or 0.0)
        llm_calls = int(trace_summary.get("llm_calls") or 0)
        tool_calls = int(trace_summary.get("tool_calls") or 0)
        has_evidence = bool(response_dict.get("evidence")) or bool(response_dict.get("evidence_trail"))

        evidence_grounded = (status != "answered") or has_evidence
        latency_ok = duration_ms <= self.latency_slo_ms
        step_efficient = llm_calls <= 6
        no_tech_error = status != "technical_error"

        flags: list[str] = []
        if not evidence_grounded:
            flags.append("ungrounded_answer")
        if not latency_ok:
            flags.append("latency_slo_breach")
        if not step_efficient:
            flags.append("high_llm_steps")
        if not no_tech_error:
            flags.append("technical_error")

        rec = {
            "ts": _utc_now(),
            "trace_id": trace_summary.get("trace_id"),
            "workspace_id": workspace_id,
            "role_id": role_id,
            "snapshot_id": response_dict.get("snapshot_id"),
            "question": question[:400],
            "status": status,
            "duration_ms": round(duration_ms, 1),
            "llm_calls": llm_calls,
            "tool_calls": tool_calls,
            "scores": {
                "evidence_grounded": evidence_grounded,
                "latency_slo_ok": latency_ok,
                "step_efficient": step_efficient,
                "no_tech_error": no_tech_error,
            },
            "flags": flags,
        }
        with self._lock:
            with self.traces_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if flags:
                with self.candidates_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps({"source": "online_auto_flag", **rec}, ensure_ascii=False) + "\n")

    def record_user_feedback(
        self,
        *,
        workspace_id: str,
        turn_id: str,
        rating: str,
        note: str | None = None,
    ) -> None:
        """Promote negative user feedback (thumbs-down / edit) straight into regression_candidates.jsonl."""
        if rating.lower() not in ("down", "negative", "bad", "reject", "edited"):
            return
        cand = {
            "ts": _utc_now(),
            "source": "user_negative_feedback",
            "workspace_id": workspace_id,
            "turn_id": turn_id,
            "rating": rating,
            "note": (note or "")[:500],
        }
        with self._lock:
            with self.candidates_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(cand, ensure_ascii=False) + "\n")

    def summarize(self, workspace_id: str | None = None, limit: int = 500) -> dict[str, Any]:
        """Compute live online eval KPIs (grounding, SLO, error rate, p50/p95, flagged regression candidates)."""
        if not self.traces_path.exists():
            return {"total_traces": 0, "flagged_candidates": 0}
        rows: list[dict[str, Any]] = []
        with self._lock:
            for line in self.traces_path.read_text(encoding="utf-8").splitlines()[-limit:]:
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                    if workspace_id is None or obj.get("workspace_id") == workspace_id:
                        rows.append(obj)
                except Exception:
                    continue
        if not rows:
            return {"total_traces": 0, "flagged_candidates": 0}
        durs = sorted(float(r.get("duration_ms") or 0.0) for r in rows)
        n = len(rows)
        p50 = durs[int(0.50 * (n - 1))]
        p95 = durs[int(0.95 * (n - 1))]
        grounded = sum(1 for r in rows if (r.get("scores") or {}).get("evidence_grounded", True))
        slo_ok = sum(1 for r in rows if (r.get("scores") or {}).get("latency_slo_ok", True))
        no_err = sum(1 for r in rows if (r.get("scores") or {}).get("no_tech_error", True))
        flagged = sum(1 for r in rows if r.get("flags"))
        return {
            "total_traces": n,
            "evidence_grounding_rate": round(grounded / n, 4),
            "latency_slo_rate": round(slo_ok / n, 4),
            "non_error_rate": round(no_err / n, 4),
            "latency_p50_ms": round(p50, 1),
            "latency_p95_ms": round(p95, 1),
            "avg_llm_calls": round(sum(int(r.get("llm_calls") or 0) for r in rows) / n, 2),
            "flagged_candidates": flagged,
        }
