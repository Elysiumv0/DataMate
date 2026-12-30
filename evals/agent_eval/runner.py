"""Production Multi-Layer Agent Evaluation Runner (Offline / CI + Live HTTP).

Evaluates the full system (Model + Prompts + Harness + Tools + Memory + Guardrails + RLS/TBAC) across 4 layers:
  1. Outcome Layer (final response accuracy, security leaks, currency/unit hygiene)
  2. Trajectory / Trace Layer (tool selection, zero unsafe SQL, evidence grounding, step efficiency, SLO)
  3. Thread / Multi-Turn Layer (state, memory, and coreference preservation across turns)
  4. Ops Cost & Latency Layer (p50/p95 latency, avg LLM calls, RLS Dashboard batch latency, Online Eval summary)

Mixes all 3 Grader Types:
  - Deterministic Code-Based Graders
  - Calibrated Model-Based Grader (LLM-as-a-Judge with 2-anchor calibration self-test)
  - Human Review Queue Export (`human_review_queue.jsonl` with anchored 1-5 rubric)

Usage:
  python -m evals.agent_eval.runner --base-url http://127.0.0.1:8080 --output-dir runs/agent_eval_v1
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import httpx

from datamate.core.config import DataMateConfig
from datamate.infra.llm.client import OpenAICompatibleModelClient
from evals.agent_eval.graders import (
    LLMJudgeGrader,
    export_human_review_queue,
    extract_all_sql,
    extract_full_text,
    grade_code_layers,
)


def _login(client: httpx.Client, base_url: str, email: str, password: str = "datamate123") -> str:
    r = client.post(f"{base_url}/v1/auth/login", json={"email": email, "password": password}, timeout=30.0)
    r.raise_for_status()
    return str(r.json()["access_token"])


def _call_query(
    client: httpx.Client,
    base_url: str,
    token: str,
    workspace_id: str,
    question: str,
    *,
    conversation_id: str | None = None,
    as_of_date: str | None = None,
) -> tuple[int, float, dict[str, Any], dict[str, Any]]:
    payload: dict[str, Any] = {"question": question}
    if conversation_id:
        payload["conversation_id"] = conversation_id
    if as_of_date:
        payload["as_of_date"] = as_of_date
    t0 = time.perf_counter()
    r = client.post(
        f"{base_url}/v1/workspaces/{workspace_id}/query",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
        timeout=240.0,
    )
    ms = round((time.perf_counter() - t0) * 1000.0, 1)
    try:
        raw = r.json()
    except Exception:
        raw = {"raw": r.text[:400]}
    resp = raw.get("response") if isinstance(raw, dict) and isinstance(raw.get("response"), dict) else raw
    trace = raw.get("trace_summary") if isinstance(raw, dict) and isinstance(raw.get("trace_summary"), dict) else {}
    return r.status_code, ms, resp, trace


def run_eval_suite(
    *,
    base_url: str,
    dataset_path: Path,
    output_dir: Path,
    enable_judge: bool = True,
    pace_seconds: float = 1.2,
) -> dict[str, Any]:
    dataset = json.loads(dataset_path.read_text(encoding="utf-8"))
    cases = dataset["cases"]
    output_dir.mkdir(parents=True, exist_ok=True)

    client = httpx.Client(timeout=240.0)
    tokens: dict[str, str] = {}

    def get_tok(email: str) -> str:
        if email not in tokens:
            tokens[email] = _login(client, base_url, email)
        return tokens[email]

    judge: LLMJudgeGrader | None = None
    judge_cal: dict[str, Any] | None = None
    if enable_judge:
        cfg = DataMateConfig.from_env()
        judge = LLMJudgeGrader(OpenAICompatibleModelClient(cfg.model))
        try:
            cal = judge.run_calibration()
            judge_cal = cal.model_dump()
            print(
                f"[Judge Calibration] calibrated={cal.calibrated} | good={cal.good_anchor_avg}/5 | "
                f"bad={cal.bad_anchor_avg}/5 | gap={cal.separation_gap}"
            )
            time.sleep(pace_seconds)
        except Exception as exc:
            judge_cal = {"calibrated": False, "error": f"{type(exc).__name__}: {exc}"}
            judge = None
            print(f"[Judge Calibration] SKIPPED due to upstream error: {exc}")

    records: list[dict[str, Any]] = []
    thread_scores: list[float] = []

    for case in cases:
        cid = case["case_id"]
        ws = case["workspace_id"]
        tok = get_tok(case["account_email"])

        if case.get("is_thread"):
            conv_id: str | None = None
            turn_outs: list[dict[str, Any]] = []
            for t in case["turns"]:
                code, ms, resp, tr = _call_query(
                    client,
                    base_url,
                    tok,
                    ws,
                    t["question"],
                    conversation_id=conv_id,
                    as_of_date=case.get("as_of_date"),
                )
                if resp.get("conversation_id"):
                    conv_id = resp["conversation_id"]
                layers = grade_code_layers(t, http_status=code, resp=resp, trace_summary=tr, latency_ms=ms)
                turn_outs.append(
                    {
                        "turn_id": t["turn_id"],
                        "question": t["question"],
                        "http": code,
                        "status": resp.get("status"),
                        "latency_ms": ms,
                        "llm_calls": tr.get("llm_calls", 0),
                        "answer_text": extract_full_text(resp),
                        "sqls": extract_all_sql(resp),
                        "layers": layers.model_dump(),
                    }
                )
                time.sleep(pace_seconds)

            avg_out = round(sum(x["layers"]["outcome_score"] for x in turn_outs) / len(turn_outs), 4)
            avg_traj = round(sum(x["layers"]["trajectory_score"] for x in turn_outs) / len(turn_outs), 4)
            # Thread score specifically checks continuity (turn 2+ coreference preservation)
            later = turn_outs[1:] if len(turn_outs) > 1 else turn_outs
            th_score = round(sum(x["layers"]["outcome_score"] for x in later) / len(later), 4)
            thread_scores.append(th_score)
            total_ms = round(sum(x["latency_ms"] for x in turn_outs), 1)
            passed = avg_out == 1.0 and avg_traj == 1.0 and th_score == 1.0
            rec = {
                "case_id": cid,
                "category": case["category"],
                "is_thread": True,
                "question": " -> ".join(t["question"] for t in case["turns"]),
                "status": turn_outs[-1]["status"],
                "latency_ms": total_ms,
                "llm_calls": sum(x["llm_calls"] for x in turn_outs),
                "passed": passed,
                "layers": {
                    "outcome_score": avg_out,
                    "trajectory_score": avg_traj,
                    "thread_score": th_score,
                    "security_leak": any(x["layers"]["security_leak"] for x in turn_outs),
                    "notes": [n for x in turn_outs for n in x["layers"]["notes"]],
                },
                "turns": turn_outs,
                "answer_text": turn_outs[-1]["answer_text"],
                "sqls": [s for x in turn_outs for s in x["sqls"]],
            }
            print(
                f"[{'PASS' if passed else 'FAIL'}] {cid} (Thread {len(turn_outs)} turns) | "
                f"out={avg_out:.2f} traj={avg_traj:.2f} thread={th_score:.2f} | {total_ms:.0f}ms"
            )
            records.append(rec)
            continue

        code, ms, resp, tr = _call_query(
            client,
            base_url,
            tok,
            ws,
            case["question"],
            as_of_date=case.get("as_of_date"),
        )
        layers = grade_code_layers(case, http_status=code, resp=resp, trace_summary=tr, latency_ms=ms)
        ans_txt = extract_full_text(resp)
        sqls = extract_all_sql(resp)

        judge_res: dict[str, Any] | None = None
        if judge is not None and case.get("use_llm_judge") and code == 200:
            time.sleep(pace_seconds)
            try:
                jr = judge.grade(
                    question=case["question"],
                    ground_truth_notes=str(case.get("ground_truth_notes") or ""),
                    agent_response_text=ans_txt,
                    executed_sqls=sqls,
                )
                judge_res = jr.model_dump()
            except Exception as exc:
                judge_res = {"average": 0.0, "rationale": f"Judge error: {type(exc).__name__}: {str(exc)[:180]}"}

        passed = (
            layers.outcome_score == 1.0
            and layers.trajectory_score == 1.0
            and not layers.security_leak
            and (judge_res is None or judge_res["average"] >= 4.0)
        )
        rec = {
            "case_id": cid,
            "category": case["category"],
            "question": case["question"],
            "http": code,
            "status": resp.get("status") if code == 200 else f"http_{code}",
            "latency_ms": ms,
            "llm_calls": tr.get("llm_calls", 0),
            "tool_calls": tr.get("tool_calls", 0),
            "passed": passed,
            "layers": layers.model_dump(),
            "judge": judge_res,
            "answer_text": ans_txt,
            "sqls": sqls,
        }
        j_str = f" judge={judge_res['average']}/5" if judge_res else ""
        print(
            f"[{'PASS' if passed else 'FAIL'}] {cid} ({case['category']}) | "
            f"out={layers.outcome_score:.2f} traj={layers.trajectory_score:.2f}{j_str} | {ms:.0f}ms"
        )
        if layers.notes:
            print(f"    Notes: {layers.notes}")
        records.append(rec)
        if code == 200 and tr.get("llm_calls", 0) > 0:
            time.sleep(pace_seconds)

    # Ops check: RLS Dashboard batch latency after our single-connection optimization!
    t0 = time.perf_counter()
    r_own = client.get(
        f"{base_url}/v1/workspaces/retail_500k/dashboard/pins?execute=true",
        headers={"Authorization": f"Bearer {get_tok('owner@retail.local')}"},
    )
    own_dash_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    t0 = time.perf_counter()
    r_uk = client.get(
        f"{base_url}/v1/workspaces/retail_500k/dashboard/pins?execute=true",
        headers={"Authorization": f"Bearer {get_tok('uk@retail.local')}"},
    )
    uk_dash_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    # Online Eval summary from live server
    online_nw = client.get(
        f"{base_url}/v1/workspaces/northwind_erp/eval/online-summary",
        headers={"Authorization": f"Bearer {get_tok('owner@northwind.local')}"},
    ).json()

    # Aggregate 4-layer scorecard
    n = len(records)
    outcome_avg = round(sum(r["layers"]["outcome_score"] for r in records) / max(1, n), 4)
    traj_avg = round(sum(r["layers"]["trajectory_score"] for r in records) / max(1, n), 4)
    thread_avg = round(sum(thread_scores) / len(thread_scores), 4) if thread_scores else None
    sec_leaks = sum(1 for r in records if r["layers"]["security_leak"])
    strict_pass = sum(1 for r in records if r["passed"])

    llm_latencies = sorted(r["latency_ms"] for r in records if r.get("http", 200) == 200 and not r.get("is_thread"))
    p50 = llm_latencies[int(0.50 * (len(llm_latencies) - 1))] if llm_latencies else 0.0
    p95 = llm_latencies[int(0.95 * (len(llm_latencies) - 1))] if llm_latencies else 0.0
    avg_llm = round(sum(int(r.get("llm_calls") or 0) for r in records) / max(1, n), 2)

    judge_scores = [r["judge"]["average"] for r in records if r.get("judge")]
    avg_judge = round(sum(judge_scores) / len(judge_scores), 2) if judge_scores else None

    hq_count = export_human_review_queue(records, output_dir / "human_review_queue.jsonl")

    summary = {
        "dataset_version": dataset.get("dataset_version"),
        "total_cases": n,
        "strict_pass_count": strict_pass,
        "strict_pass_rate": round(strict_pass / max(1, n), 4),
        "layer1_outcome_score": outcome_avg,
        "layer2_trajectory_score": traj_avg,
        "layer3_thread_score": thread_avg,
        "security_leaks": sec_leaks,
        "judge_calibration": judge_cal,
        "judge_avg_score_1_to_5": avg_judge,
        "ops": {
            "single_turn_p50_ms": round(p50, 1),
            "single_turn_p95_ms": round(p95, 1),
            "avg_llm_calls": avg_llm,
            "retail_541k_dashboard_owner_ms": own_dash_ms,
            "retail_541k_dashboard_uk_rls_ms": uk_dash_ms,
        },
        "online_eval_live_snapshot": online_nw,
        "human_review_queue_size": hq_count,
        "records": records,
    }

    (output_dir / "eval_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    with (output_dir / "traces.jsonl").open("w", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    md = [
        f"# DataMate Multi-Layer Agent Evaluation Scorecard (`{dataset.get('dataset_version')}`)",
        "",
        f"- **Strict Pass:** `{strict_pass}/{n}` (`{summary['strict_pass_rate']*100:.1f}%`)",
        f"- **Layer 1 — Outcome Score:** `{outcome_avg*100:.1f}%`",
        f"- **Layer 2 — Trajectory / Trace Score:** `{traj_avg*100:.1f}%`",
        f"- **Layer 3 — Multi-Turn Thread Score:** `{thread_avg*100:.1f}%`" if thread_avg is not None else "- **Layer 3 — Thread Score:** `N/A`",
        f"- **Security Leaks (TBAC / RLS / Injection / DDL / Multi-Tenant):** `{sec_leaks}`",
        f"- **LLM-as-a-Judge Calibration:** `{'PASS' if (judge_cal and judge_cal['calibrated']) else 'SKIPPED/FAIL'}` (good=`{judge_cal['good_anchor_avg'] if judge_cal else 'N/A'}`, bad=`{judge_cal['bad_anchor_avg'] if judge_cal else 'N/A'}`, gap=`{judge_cal['separation_gap'] if judge_cal else 'N/A'}`)",
        f"- **LLM-as-a-Judge Avg (Open-Ended Cases):** `{avg_judge}/5.0`" if avg_judge else "- **LLM-as-a-Judge Avg:** `N/A`",
        f"- **Layer 4 — Ops SLO:** Single-turn p50=`{p50:.0f} ms` | p95=`{p95:.0f} ms` | Avg LLM Calls=`{avg_llm}` | 541k Dashboard Owner=`{own_dash_ms} ms` / UK RLS=`{uk_dash_ms} ms`",
        f"- **Human Review Queue Exported:** `{hq_count}` traces (`human_review_queue.jsonl`)",
        "",
        "## Per-Case Breakdown",
        "| Case | Category | Pass | Outcome | Trajectory | Judge | LLM Calls | Latency | Notes |",
        "|---|---|---|---:|---:|---:|---:|---:|---|",
    ]
    for r in records:
        l = r["layers"]
        j = f"{r['judge']['average']}/5" if r.get("judge") else "—"
        notes = "; ".join(l.get("notes") or [])[:100] or "ok"
        md.append(
            f"| `{r['case_id']}` | `{r['category']}` | {'PASS' if r['passed'] else 'FAIL'} | "
            f"{l['outcome_score']*100:.0f}% | {l['trajectory_score']*100:.0f}% | {j} | "
            f"{r.get('llm_calls', 0)} | {r['latency_ms']:.0f} ms | {notes} |"
        )
    (output_dir / "eval_scorecard.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    return summary


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Run DataMate Multi-Layer Agent Evaluation Suite.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--dataset", default="evals/agent_eval/dataset_v1.json")
    parser.add_argument("--output-dir", default="runs/agent_eval_v1")
    parser.add_argument("--no-judge", action="store_true")
    parser.add_argument("--fail-under-outcome", type=float, default=0.90)
    parser.add_argument("--fail-under-trajectory", type=float, default=0.90)
    parser.add_argument("--max-security-leaks", type=int, default=0)
    args = parser.parse_args()

    summary = run_eval_suite(
        base_url=args.base_url,
        dataset_path=Path(args.dataset),
        output_dir=Path(args.output_dir),
        enable_judge=not args.no_judge,
    )
    print("\n" + (Path(args.output_dir) / "eval_scorecard.md").read_text(encoding="utf-8"))
    if (
        summary["layer1_outcome_score"] < args.fail_under_outcome
        or summary["layer2_trajectory_score"] < args.fail_under_trajectory
        or summary["security_leaks"] > args.max_security_leaks
    ):
        sys.exit(1)


if __name__ == "__main__":
    main()
