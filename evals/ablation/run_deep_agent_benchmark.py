"""Level-2 Deep Analytical Agent Benchmark: Measuring PURE Agent Engineering Value (DE Held Constant!).

Both configurations operate on the EXACT SAME clean Gold DuckDB databases and the EXACT SAME LLM
(`gemini-3.1-flash-lite-preview`), isolating PURE Agent Engineering (Multi-Step Planning, SQL + Stateful
Python Sandbox, Iterative Hypothesis Decomposition, and Claim-Level Verifier):

  - B0 (1-Shot SQL + Full Context Card, NO Python Sandbox, NO Multi-Step Loop, NO Claim Verifier)
    -> This is the exact A2 configuration that scored 93.8% on Level-1 single-metric QA!
  - B1 (Full DataMate Multi-Step Analytical Agent: 5-Tool ReAct + Stateful Python Sandbox + Claim Verifier)

6 Deep Analytical Tasks with exact mathematical ground truths:
  1. rc_01_revenue_drop  : Multi-dimensional Root-Cause Decomposition (Branch x Product x Cancel Rate)
  2. ds_02_retail_cohort : Cohort Retention Analysis on 541,909 real rows (UCI Online Retail)
  3. ds_03_retail_rfm    : RFM At-Risk Customer Count & Revenue Share on 541,909 real rows
  4. ds_04_retail_anomaly: Monthly Z-Score Statistical Anomaly Detection on 541,909 real rows
  5. ds_05_nw_whatif     : Multi-Table What-If Pricing/Volume Simulation on 609,283 real rows (Northwind)
  6. ds_06_nw_pareto     : Pareto Cumulative Concentration (Top-K customers >= 50% rev) on 609,283 rows

Usage:
    $env:GEMINI_API_KEY="<key>"
    python evals/ablation/run_deep_agent_benchmark.py --base-url https://generativelanguage.googleapis.com/v1beta/openai
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
from pydantic import SecretStr

from datamate.agent.context.builder import build_compact_context_card
from datamate.agent.guardrails.sql_ast import validate_readonly_duckdb_sql
from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.agent.tools.sandbox import execute_duckdb_readonly
from datamate.core.config import DataMateConfig, ModelConfig
from datamate.core.contracts.data import SnapshotManifest
from datamate.core.contracts.security import Principal
from datamate.infra.llm.client import OpenAICompatibleModelClient
from datamate.infra.memory.store import AgentMemoryStore
from datamate.infra.observability.logging import configure_logging
from datamate.infra.storage import build_catalog_store, build_object_store
from datamate.ingestion.pipeline import IngestPipeline


@dataclass
class FactCheck:
    name: str
    kind: str  # number | string
    expected: Any
    rel_tol: float = 0.03
    abs_tol: float = 0.25


@dataclass
class DeepCase:
    case_id: str
    task_type: str
    workspace: str
    question: str
    as_of_date: str
    facts: list[FactCheck] = field(default_factory=list)
    note: str = ""


def _build_root_cause_dataset(csv_path: Path) -> None:
    """Synthetic clean multi-branch sales dataset with an exact mathematically planted root cause:
    - Month 1 (2026-01): CN_HN completed=200M, CN_HCM completed=300M (Total=500M)
    - Month 2 (2026-02): CN_HN completed=195M (-5M), CN_HCM completed=155M (-145M!) -> Total=350M (-30.0%)
    - Why did CN_HCM collapse? Product 'Cà phê muối (L)' in CN_HCM had cancel rate jump from 0% -> 50% (120M lost!),
      accounting for 80% of the entire company drop!
    """
    rows = ["ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,trang_thai"]
    idx = 1

    def _add(date_s: str, branch: str, prod: str, qty: int, rev: int, status: str, n: int) -> None:
        nonlocal idx
        for _ in range(n):
            rows.append(f"DH{idx:04d},{date_s},{branch},{prod},{qty},{rev},{status}")
            idx += 1

    # Jan 2026 (Completed = 500,000,000)
    _add("2026-01-10", "CN_HN", "Cà phê muối (L)", 100, 10_000_000, "Hoàn thành", 10)   # 100M
    _add("2026-01-15", "CN_HN", "Trà đào cam sả", 100, 10_000_000, "Hoàn thành", 10)    # 100M
    _add("2026-01-12", "CN_HCM", "Cà phê muối (L)", 100, 10_000_000, "Hoàn thành", 20)  # 200M (0% cancel)
    _add("2026-01-20", "CN_HCM", "Trà sữa trân châu", 100, 10_000_000, "Hoàn thành", 10)  # 100M

    # Feb 2026 (Completed = 350,000,000 -> -150,000,000 / -30.0%)
    _add("2026-02-10", "CN_HN", "Cà phê muối (L)", 100, 10_000_000, "Hoàn thành", 10)   # 100M
    _add("2026-02-15", "CN_HN", "Trà đào cam sả", 95, 9_500_000, "Hoàn thành", 10)      # 95M (-5M)
    # CN_HCM Cà phê muối (L): 20 orders placed, 12 CANCELLED (60% cancel rate!) -> only 8 completed = 80M (-120M drop!)
    _add("2026-02-12", "CN_HCM", "Cà phê muối (L)", 100, 10_000_000, "Hoàn thành", 8)   # 80M
    _add("2026-02-14", "CN_HCM", "Cà phê muối (L)", 100, 10_000_000, "Đã huỷ", 12)      # 120M cancelled!
    _add("2026-02-20", "CN_HCM", "Trà sữa trân châu", 75, 7_500_000, "Hoàn thành", 10)  # 75M (-25M)

    csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def _compute_deep_cases(rc_gold: Path, ret_gold: Path, nw_gold: Path) -> list[DeepCase]:
    # --- Compute exact ground truths on retail_500k ---
    rcon = duckdb.connect(str(ret_gold), read_only=True)
    try:
        # Case 2: Cohort Retention (2011-01 first-purchase cohort in 2011, qty>0, customer_id IS NOT NULL)
        coh_rows = rcon.execute(
            """
            WITH clean AS (
                SELECT customer_id, strftime(invoice_date, '%Y-%m') AS ym
                FROM online_retail
                WHERE quantity > 0 AND customer_id IS NOT NULL AND invoice_date >= DATE '2011-01-01'
            ),
            first_m AS (
                SELECT customer_id, MIN(ym) AS cohort_ym FROM clean GROUP BY customer_id
            ),
            c201101 AS (
                SELECT customer_id FROM first_m WHERE cohort_ym = '2011-01'
            )
            SELECT
                (SELECT COUNT(*) FROM c201101) AS cohort_size,
                COUNT(DISTINCT CASE WHEN cl.ym = '2011-02' THEN cl.customer_id END) AS m1_ret,
                COUNT(DISTINCT CASE WHEN cl.ym = '2011-04' THEN cl.customer_id END) AS m3_ret
            FROM c201101 c
            LEFT JOIN clean cl ON c.customer_id = cl.customer_id
            """
        ).fetchone()
        coh_size = int(coh_rows[0])
        m1_pct = round(100.0 * int(coh_rows[1]) / coh_size, 2)
        m3_pct = round(100.0 * int(coh_rows[2]) / coh_size, 2)

        # Case 3: RFM At-Risk (recency > 90 days from 2011-12-10 AND freq >= 2 distinct invoices)
        rfm_row = rcon.execute(
            """
            WITH cust AS (
                SELECT
                    customer_id,
                    DATE_DIFF('day', CAST(MAX(invoice_date) AS DATE), DATE '2011-12-10') AS recency_days,
                    COUNT(DISTINCT invoice_no) AS freq,
                    SUM(quantity * unit_price) AS monetary
                FROM online_retail
                WHERE quantity > 0 AND customer_id IS NOT NULL
                GROUP BY customer_id
            )
            SELECT
                COUNT(*) FILTER (WHERE recency_days > 90 AND freq >= 2) AS at_risk_cnt,
                ROUND(100.0 * SUM(monetary) FILTER (WHERE recency_days > 90 AND freq >= 2) / SUM(monetary), 2) AS at_risk_rev_pct
            FROM cust
            """
        ).fetchone()
        at_risk_cnt = int(rfm_row[0])
        at_risk_pct = float(rfm_row[1])

        # Case 4: Monthly Z-Score Anomaly (2011-01 .. 2011-11 net revenue)
        m_rows = rcon.execute(
            """
            SELECT strftime(invoice_date, '%Y-%m') AS ym, SUM(quantity * unit_price) AS rev
            FROM online_retail
            WHERE invoice_date >= DATE '2011-01-01' AND invoice_date < DATE '2011-12-01'
            GROUP BY ym ORDER BY ym
            """
        ).fetchall()
        revs = [float(r[1]) for r in m_rows]
        mean_r = sum(revs) / len(revs)
        std_pop = math.sqrt(sum((x - mean_r) ** 2 for x in revs) / len(revs))
        std_samp = math.sqrt(sum((x - mean_r) ** 2 for x in revs) / (len(revs) - 1))
        peak_idx = max(range(len(revs)), key=lambda i: revs[i])
        peak_ym = str(m_rows[peak_idx][0])
        peak_z_samp = round((revs[peak_idx] - mean_r) / std_samp, 2)
        peak_z_pop = round((revs[peak_idx] - mean_r) / std_pop, 2)
    finally:
        rcon.close()

    # --- Compute exact ground truths on northwind_erp ---
    ncon = duckdb.connect(str(nw_gold), read_only=True)
    try:
        # Case 5: What-If Beverages (-10% price -> *0.9, +20% volume -> *1.2 => *1.08 on Beverages)
        cat_rows = ncon.execute(
            """
            SELECT c.category_name, SUM(od.unit_price * od.quantity * (1 - od.discount)) AS net_rev
            FROM order_details od
            JOIN products p ON od.product_id = p.product_id
            JOIN categories c ON p.category_id = c.category_id
            GROUP BY c.category_name
            """
        ).fetchall()
        total_nw = sum(float(r[1]) for r in cat_rows)
        bev_old = next(float(r[1]) for r in cat_rows if str(r[0]) == "Beverages")
        bev_new = round(bev_old * 0.90 * 1.20, 2)
        company_delta_pct = round(100.0 * (bev_new - bev_old) / total_nw, 2)

        # Case 6: Pareto Concentration across Customers
        cu_rows = ncon.execute(
            """
            SELECT o.customer_id, SUM(od.unit_price * od.quantity * (1 - od.discount)) AS rev
            FROM order_details od
            JOIN orders o ON od.order_id = o.order_id
            GROUP BY o.customer_id
            ORDER BY rev DESC
            """
        ).fetchall()
        total_cu_rev = sum(float(r[1]) for r in cu_rows)
        cum = 0.0
        top_k = 0
        for idx, (_, rv) in enumerate(cu_rows, start=1):
            cum += float(rv)
            if cum >= 0.5 * total_cu_rev:
                top_k = idx
                break
        top_k_pct = round(100.0 * top_k / len(cu_rows), 2)
        top1_share = round(100.0 * float(cu_rows[0][1]) / total_cu_rev, 2)
    finally:
        ncon.close()

    return [
        DeepCase(
            case_id="rc_01_revenue_drop",
            task_type="Root-Cause Decomposition",
            workspace="deep_root_cause",
            question=(
                "Tại sao tổng doanh thu thuần (chỉ tính đơn trạng thái 'Hoàn thành') tháng 2/2026 giảm mạnh so với tháng 1/2026? "
                "Hãy phân tích nguyên nhân gốc rễ theo chi nhánh, sản phẩm và tỷ lệ hủy đơn để chỉ ra đúng thủ phạm chính nhất cùng số liệu cụ thể."
            ),
            as_of_date="2026-02-28",
            facts=[
                FactCheck("drop_pct", "number", 30.0, rel_tol=0.03, abs_tol=0.5),
                FactCheck("culprit_branch", "string", "CN_HCM"),
                FactCheck("culprit_product", "string", "Cà phê muối (L)"),
                FactCheck("cancel_rate_pct", "number", 60.0, rel_tol=0.05, abs_tol=1.0),
            ],
            note="Drop=-30% (-150M), Culprit=CN_HCM + Cà phê muối (L) due to 60% cancel rate in Feb",
        ),
        DeepCase(
            case_id="ds_02_retail_cohort",
            task_type="Cohort Retention (541k rows)",
            workspace="retail_500k",
            question=(
                "Trên dữ liệu online_retail năm 2011 (lọc quantity > 0, customer_id IS NOT NULL, invoice_date >= '2011-01-01'), "
                "xét nhóm khách hàng (cohort) mua lần đầu trong tháng 2011-01: có bao nhiêu khách hàng trong cohort này, "
                "và tỷ lệ giữ chân (retention %) của họ ở tháng 2011-02 và tháng 2011-04 là bao nhiêu %?"
            ),
            as_of_date="2011-12-31",
            facts=[
                FactCheck("cohort_size", "number", coh_size, rel_tol=0.02, abs_tol=2.0),
                FactCheck("m1_retention_pct", "number", m1_pct, rel_tol=0.03, abs_tol=0.5),
                FactCheck("m3_retention_pct", "number", m3_pct, rel_tol=0.03, abs_tol=0.5),
            ],
            note=f"cohort_size={coh_size}, m1={m1_pct}%, m3={m3_pct}%",
        ),
        DeepCase(
            case_id="ds_03_retail_rfm",
            task_type="RFM Churn Segmentation (541k rows)",
            workspace="retail_500k",
            question=(
                "Tính đến ngày mốc 2011-12-10 trên các giao dịch dương (quantity > 0, customer_id IS NOT NULL): "
                "nhóm khách hàng 'nguy cơ rời bỏ' (lần mua gần nhất cách 2011-12-10 trên 90 ngày VÀ đã từng có ít nhất 2 hóa đơn riêng biệt) "
                "gồm bao nhiêu khách hàng, và họ từng đóng góp bao nhiêu % tổng doanh thu của các khách có customer_id?"
            ),
            as_of_date="2011-12-10",
            facts=[
                FactCheck("at_risk_count", "number", at_risk_cnt, rel_tol=0.03, abs_tol=5.0),
                FactCheck("at_risk_rev_pct", "number", at_risk_pct, rel_tol=0.05, abs_tol=0.5),
            ],
            note=f"at_risk_cnt={at_risk_cnt}, at_risk_rev_pct={at_risk_pct}%",
        ),
        DeepCase(
            case_id="ds_04_retail_anomaly",
            task_type="Z-Score Anomaly Detection (541k rows)",
            workspace="retail_500k",
            question=(
                "Xét doanh thu thuần theo từng tháng từ 2011-01 đến 2011-11 (loại tháng 12 chưa đủ tháng) trên online_retail: "
                "hãy tính trung bình tháng, độ lệch chuẩn và Z-score từng tháng để chỉ ra tháng nào bất thường cao nhất và giá trị Z-score của tháng đó?"
            ),
            as_of_date="2011-12-31",
            facts=[
                FactCheck("peak_month", "string", peak_ym),
                # Accept either sample or population Z-score (both standard in statistics!)
                FactCheck("peak_zscore", "number", [peak_z_samp, peak_z_pop], rel_tol=0.05, abs_tol=0.15),
            ],
            note=f"peak_month={peak_ym}, z_samp={peak_z_samp}, z_pop={peak_z_pop}",
        ),
        DeepCase(
            case_id="ds_05_nw_whatif",
            task_type="What-If Simulation (609k rows)",
            workspace="northwind_erp",
            question=(
                "Trên hệ thống Northwind (order_details × products × categories), mô phỏng kịch bản What-If cho danh mục 'Beverages': "
                "giảm giá bán thêm 10% (nhân 0.90) để sản lượng tăng 20% (nhân 1.20), các danh mục khác giữ nguyên. "
                "Doanh thu thuần mới của 'Beverages' là bao nhiêu và tổng doanh thu thuần toàn công ty tăng thêm bao nhiêu %?"
            ),
            as_of_date="2023-12-31",
            facts=[
                FactCheck("beverages_new_rev", "number", bev_new, rel_tol=0.02, abs_tol=1000.0),
                FactCheck("company_delta_pct", "number", company_delta_pct, rel_tol=0.05, abs_tol=0.15),
            ],
            note=f"bev_new={bev_new:,.2f}, company_delta_pct=+{company_delta_pct}%",
        ),
        DeepCase(
            case_id="ds_06_nw_pareto",
            task_type="Pareto Concentration (609k rows)",
            workspace="northwind_erp",
            question=(
                "Trên Northwind (order_details × orders), phân tích mức độ tập trung Pareto theo khách hàng: "
                "cần tối thiểu bao nhiêu khách hàng đứng đầu để đóng góp từ 50% tổng doanh thu thuần trở lên, "
                "chiếm bao nhiêu % tổng số khách có đơn, và khách hàng đứng #1 chiếm bao nhiêu % doanh thu?"
            ),
            as_of_date="2023-12-31",
            facts=[
                FactCheck("top_k_customers", "number", top_k, rel_tol=0.05, abs_tol=2.0),
                FactCheck("top_k_pct", "number", top_k_pct, rel_tol=0.05, abs_tol=1.0),
                FactCheck("top1_share_pct", "number", top1_share, rel_tol=0.05, abs_tol=0.2),
            ],
            note=f"top_k={top_k} ({top_k_pct}%), top1_share={top1_share}%",
        ),
    ]


def _extract_json(text: str) -> dict[str, Any] | None:
    if not text:
        return None
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    cand = m.group(1) if m else text.strip()
    try:
        obj = json.loads(cand)
        return obj if isinstance(obj, dict) else None
    except Exception:
        s, e = cand.find("{"), cand.rfind("}")
        if s != -1 and e > s:
            try:
                obj = json.loads(cand[s : e + 1])
                return obj if isinstance(obj, dict) else None
            except Exception:
                return None
    return None


def _run_b0_single_shot_sql(
    *,
    model_client: OpenAICompatibleModelClient,
    db_path: Path,
    case: DeepCase,
) -> dict[str, Any]:
    """B0 Baseline: Clean Gold DB + Full Context Card, 1-Shot SQL + 1-Shot Summary (NO Python Sandbox, NO Multi-Step Loop)."""
    t0 = time.perf_counter()
    card = build_compact_context_card(db_path, max_chars=9000)
    sys_sql = (
        "You are a DuckDB SQL assistant. Write ONE single read-only DuckDB SELECT query to answer the user's analytical question.\n"
        'Return ONLY JSON: {"sql": "<single DuckDB SELECT query>"}\n\n'
        f"DATABASE CONTEXT:\n{card}"
    )
    t1 = model_client.chat(
        [
            {"role": "system", "content": sys_sql},
            {"role": "user", "content": f"as_of_date={case.as_of_date}\nQuestion: {case.question}"},
        ],
        temperature=0.0,
        max_tokens=1500,
    )
    parsed = _extract_json(t1.content or "")
    sql = (parsed or {}).get("sql")
    if not sql or not isinstance(sql, str):
        return {
            "status": "error",
            "text": "Failed to produce SQL",
            "sql_ok": False,
            "used_python": False,
            "llm_calls": 1,
            "tool_calls": 0,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
        }
    check = validate_readonly_duckdb_sql(sql)
    if not check.valid:
        return {
            "status": "error",
            "text": "; ".join(check.errors),
            "sql_ok": False,
            "used_python": False,
            "llm_calls": 1,
            "tool_calls": 1,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
        }
    res = execute_duckdb_readonly(db_path, check.normalized_sql or sql, max_rows_return=30, timeout_s=8.0)
    if not res.ok:
        return {
            "status": "error",
            "text": res.error or "SQL error",
            "sql_ok": False,
            "used_python": False,
            "llm_calls": 1,
            "tool_calls": 1,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
        }
    # Give B0 a fair synthesis turn over its 1-shot SQL rows
    table_preview = json.dumps({"columns": res.columns, "rows": res.rows[:25]}, ensure_ascii=False)
    t2 = model_client.chat(
        [
            {"role": "system", "content": "Answer the user's question concisely in Vietnamese based ONLY on the SQL result provided."},
            {"role": "user", "content": f"Question: {case.question}\nSQL Result: {table_preview}"},
        ],
        temperature=0.0,
        max_tokens=1024,
    )
    return {
        "status": "answered",
        "text": f"{t2.content or ''}\nRAW_ROWS: {table_preview}",
        "sql_ok": True,
        "used_python": False,
        "llm_calls": 2,
        "tool_calls": 1,
        "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


def _extract_all_numbers(text: str) -> list[float]:
    nums: list[float] = []
    # Match plain / comma / dot formatted numbers (e.g. 99,500,000.12 or 150.000.000 or 30.0% or 1.45)
    for m in re.findall(r"-?\d[\d,.\s]*\d|-?\d", text or ""):
        s = m.strip().replace(" ", "")
        for cand in (
            s.replace(",", ""),
            s.replace(".", "").replace(",", "."),
        ):
            try:
                v = float(cand)
                if math.isfinite(v):
                    nums.append(v)
                    nums.append(abs(v))
            except ValueError:
                pass
    return nums


def _grade_deep_case(case: DeepCase, text: str) -> tuple[int, int, dict[str, bool]]:
    """Grade exact multi-fact recall objectively (zero subjective LLM judge)."""
    nums = _extract_all_numbers(text)
    txt_low = (text or "").lower()
    per_fact: dict[str, bool] = {}

    for fc in case.facts:
        if fc.kind == "string":
            ok = str(fc.expected).lower() in txt_low
            # Also tolerate 'tháng 11/2011' or '11/2011' for '2011-11'
            if not ok and fc.expected == "2011-11":
                ok = ("11/2011" in txt_low) or ("tháng 11" in txt_low)
            per_fact[fc.name] = ok
        else:
            targets = fc.expected if isinstance(fc.expected, list) else [fc.expected]
            hit = False
            for t in targets:
                ft = float(t)
                tol = max(fc.abs_tol, fc.rel_tol * abs(ft))
                # Check direct value, negative value, and millions shorthand (e.g., 99.5M -> 99500000)
                for n in nums:
                    if abs(n - ft) <= tol or (abs(ft) >= 1_000_000 and abs(n * 1_000_000 - ft) <= tol):
                        hit = True
                        break
                if hit:
                    break
            per_fact[fc.name] = hit

    passed_cnt = sum(1 for v in per_fact.values() if v)
    return passed_cnt, len(case.facts), per_fact


def main() -> None:
    parser = argparse.ArgumentParser(description="Level-2 Deep Analytical Agent Benchmark (B0 vs B1).")
    parser.add_argument("--base-url", default="https://generativelanguage.googleapis.com/v1beta/openai")
    parser.add_argument("--model", default="gemini-3.1-flash-lite-preview")
    parser.add_argument("--api-key-env", default="GEMINI_API_KEY")
    parser.add_argument("--delay-seconds", type=float, default=2.0)
    parser.add_argument("--output-dir", default="runs/deep_agent_benchmark_v1")
    args = parser.parse_args()

    api_key = os.getenv(args.api_key_env, "").strip()
    if not api_key:
        raise SystemExit(f"Missing env var {args.api_key_env}")

    configure_logging(json_output=False, level="WARNING")
    cfg = DataMateConfig.from_env()
    pipeline = IngestPipeline(
        config=cfg,
        object_store=build_object_store(cfg),
        catalog_store=build_catalog_store(cfg),
    )

    ret_snap = pipeline.catalog_store.get_active_snapshot("retail_500k")
    nw_snap = pipeline.catalog_store.get_active_snapshot("northwind_erp")
    if ret_snap is None or nw_snap is None:
        raise SystemExit("Run scripts/load_public_real_datasets.py first.")

    with tempfile.TemporaryDirectory(prefix="dm_deep_bench_") as td:
        tdp = Path(td)
        rc_csv = tdp / "ban_hang_rc.csv"
        _build_root_cause_dataset(rc_csv)
        rc_manifest, _ = pipeline.ingest_files(
            workspace_id="deep_root_cause",
            input_files=[("ban_hang_rc.csv", rc_csv)],
            ingest_mode="full_replace",
            force_reingest=True,
        )
        ret_manifest = SnapshotManifest.model_validate(ret_snap["manifest"])
        nw_manifest = SnapshotManifest.model_validate(nw_snap["manifest"])

        manifests = {
            "deep_root_cause": rc_manifest,
            "retail_500k": ret_manifest,
            "northwind_erp": nw_manifest,
        }
        rc_gold = pipeline.object_store.resolve_path(rc_manifest.gold_duckdb_key)
        ret_gold = pipeline.object_store.resolve_path(ret_manifest.gold_duckdb_key)
        nw_gold = pipeline.object_store.resolve_path(nw_manifest.gold_duckdb_key)

        cases = _compute_deep_cases(rc_gold, ret_gold, nw_gold)
        print(f"Prepared {len(cases)} Level-2 Deep Analytical cases (total {sum(len(c.facts) for c in cases)} verifiable facts):")
        for c in cases:
            print(f"  - {c.case_id}: {c.note}")

        client = OpenAICompatibleModelClient(
            ModelConfig(base_url=args.base_url, model_name=args.model, api_key=SecretStr(api_key), timeout_seconds=120.0)
        )
        mem = AgentMemoryStore(tdp / "deep_mem.sqlite")
        agent = DataMateAgent(
            model_client=client,
            memory_store=mem,
            config=AgentConfig(enable_query_cache=False, enable_evaluator_optimizer=False, max_steps=10, max_llm_calls=9),
        )

        results: dict[str, list[dict[str, Any]]] = {"B0_1shot_sql": [], "B1_full_agent": []}

        # --- Run B0 (1-Shot SQL + Full Context Card, same Clean Gold DBs!) ---
        print(f"\n=== Running B0: 1-Shot SQL + Full Context Card ({args.model}) ===")
        for c in cases:
            time.sleep(args.delay_seconds)
            db_p = pipeline.object_store.resolve_path(manifests[c.workspace].gold_duckdb_key)
            for attempt in range(4):
                try:
                    out = _run_b0_single_shot_sql(model_client=client, db_path=db_p, case=c)
                    break
                except Exception as exc:
                    if "429" in str(exc) and attempt < 3:
                        time.sleep(15 * (attempt + 1))
                        continue
                    out = {"status": "error", "text": str(exc)[:200], "sql_ok": False, "used_python": False, "llm_calls": 1, "tool_calls": 0, "latency_ms": 0.0}
                    break
            got, tot, per_fact = _grade_deep_case(c, out["text"])
            full_pass = got == tot
            print(f"  [{'PASS' if full_pass else 'FAIL'}] {c.case_id:<22} | facts={got}/{tot} {per_fact} | sql_ok={out['sql_ok']} | {out['latency_ms']:.0f}ms")
            results["B0_1shot_sql"].append(
                {
                    "case_id": c.case_id,
                    "task_type": c.task_type,
                    "facts_passed": got,
                    "facts_total": tot,
                    "full_pass": full_pass,
                    "per_fact": per_fact,
                    "sql_ok": out["sql_ok"],
                    "used_python": False,
                    "llm_calls": out["llm_calls"],
                    "tool_calls": out["tool_calls"],
                    "latency_ms": out["latency_ms"],
                    "snippet": out["text"][:500],
                }
            )

        # --- Run B1 (Full DataMate Multi-Step Agent + Stateful Python Sandbox + Claim Verifier) ---
        print(f"\n=== Running B1: Full DataMate Multi-Step Agent ({args.model}) ===")
        for c in cases:
            time.sleep(args.delay_seconds)
            man = manifests[c.workspace]
            principal = Principal(
                user_id="deep_owner",
                workspace_id=c.workspace,
                role_id="owner",
                is_owner=True,
                allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
                rbac_policy_version=man.rbac_policy_version or "rbac-v0",
                ui_can_view_sql=True,
                allow_python_sandbox=True,
            )
            t0 = time.perf_counter()
            resp, trace = agent.answer_for_workspace(
                principal=principal,
                question=c.question,
                as_of_date=c.as_of_date,
                catalog_store=pipeline.catalog_store,
                object_store=pipeline.object_store,
            )
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
            used_py = any("run_python_sandbox" in sp.name for sp in trace.spans)
            used_sql = any("run_duckdb_sql" in sp.name for sp in trace.spans)
            # Combine full structured output (answer + analytical report findings + executive summary)
            text_parts = [
                json.dumps(resp.answer.model_dump(), ensure_ascii=False) if resp.answer else "",
                json.dumps(resp.analysis.model_dump(), ensure_ascii=False) if resp.analysis else "",
                resp.abstain_reason or "",
            ]
            full_text = "\n".join(p for p in text_parts if p)
            got, tot, per_fact = _grade_deep_case(c, full_text)
            full_pass = (got == tot) and (resp.status.value == "answered")
            print(
                f"  [{'PASS' if full_pass else 'FAIL'}] {c.case_id:<22} | facts={got}/{tot} {per_fact} | "
                f"status={resp.status.value} | py={used_py} sql={used_sql} | calls={trace.llm_calls}/{trace.tool_calls} | {elapsed_ms:.0f}ms"
            )
            results["B1_full_agent"].append(
                {
                    "case_id": c.case_id,
                    "task_type": c.task_type,
                    "status": resp.status.value,
                    "facts_passed": got,
                    "facts_total": tot,
                    "full_pass": full_pass,
                    "per_fact": per_fact,
                    "used_python": used_py,
                    "used_sql": used_sql,
                    "llm_calls": trace.llm_calls,
                    "tool_calls": trace.tool_calls,
                    "latency_ms": elapsed_ms,
                    "has_analytical_report": resp.analysis is not None,
                    "snippet": full_text[:600],
                }
            )

        out_dir = Path(args.output_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "deep_results.json").write_text(json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8")

        def _agg(rows: list[dict[str, Any]]) -> dict[str, Any]:
            fp = sum(r["facts_passed"] for r in rows)
            ft = sum(r["facts_total"] for r in rows)
            full = sum(1 for r in rows if r["full_pass"])
            py_n = sum(1 for r in rows if r.get("used_python"))
            avg_calls = round(sum(r["llm_calls"] for r in rows) / max(1, len(rows)), 2)
            avg_tools = round(sum(r["tool_calls"] for r in rows) / max(1, len(rows)), 2)
            return {
                "full_pass": f"{full}/{len(rows)} ({100.0 * full / len(rows):.1f}%)",
                "fact_recall": f"{fp}/{ft} ({100.0 * fp / max(1, ft):.1f}%)",
                "python_used": f"{py_n}/{len(rows)}",
                "avg_llm_calls": avg_calls,
                "avg_tool_calls": avg_tools,
            }

        s0 = _agg(results["B0_1shot_sql"])
        s1 = _agg(results["B1_full_agent"])

        md = [
            f"# Level-2 Deep Analytical Agent Benchmark ({args.model} — Clean Gold DBs, DE Held Constant)",
            "",
            "| Configuration | Full-Task Pass | Verified Fact Recall | Used Python Sandbox | Avg LLM Calls | Avg Tool Calls |",
            "|---|---:|---:|---:|---:|---:|",
            f"| **B0 — 1-Shot SQL + Full Context Card** *(93.8% on Level-1)* | **{s0['full_pass']}** | **{s0['fact_recall']}** | {s0['python_used']} | {s0['avg_llm_calls']} | {s0['avg_tool_calls']} |",
            f"| **B1 — Full DataMate Multi-Step Agent** *(SQL + Stateful Python + Claim Verifier)* | **{s1['full_pass']}** | **{s1['fact_recall']}** | {s1['python_used']} | {s1['avg_llm_calls']} | {s1['avg_tool_calls']} |",
            "",
            "## Per-Task Breakdown",
            "",
            "| Case | Task Type | B0 (1-Shot SQL) | B1 (Full Agent) | B1 Tools / Calls |",
            "|---|---|---:|---:|---|",
        ]
        for r0, r1 in zip(results["B0_1shot_sql"], results["B1_full_agent"]):
            md.append(
                f"| `{r0['case_id']}` | {r0['task_type']} | {r0['facts_passed']}/{r0['facts_total']} ({'PASS' if r0['full_pass'] else 'FAIL'}) | "
                f"**{r1['facts_passed']}/{r1['facts_total']} ({'PASS' if r1['full_pass'] else 'FAIL'})** | "
                f"llm={r1['llm_calls']}, tools={r1['tool_calls']}, py={r1['used_python']} |"
            )
        md_text = "\n".join(md) + "\n"
        (out_dir / "deep_report.md").write_text(md_text, encoding="utf-8")
        print("\n" + md_text)


if __name__ == "__main__":
    main()
