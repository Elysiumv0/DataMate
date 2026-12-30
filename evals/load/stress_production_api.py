"""Local Production-Parity Load, Multi-Tenant Security, Live-WAP & Chaos Stress Test.

Simulates ~10,000-MAU peak concurrency (100 concurrent virtual users over real HTTP + SSE against
FastAPI + Uvicorn + DuckDB + SQLite Catalog/Memory) to surface real production failure modes:
  1. Event-loop blocking & threadpool saturation
  2. SQLite / DuckDB lock contention during live WAP hot-swap ingest under active read traffic
  3. Cross-role cache poisoning (owner vs operator) & cross-branch RLS leakage under concurrency
  4. Unhandled HTTP 500s under injected 5% upstream LLM chaos faults
  5. Memory leaks & Prometheus /metrics observability accuracy
"""

from __future__ import annotations

import asyncio
import ctypes
import json
import os
import random
import socket
import statistics
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import uvicorn

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.core.config import DataMateConfig
from datamate.core.contracts.security import Principal
from datamate.infra.llm.client import ModelTurn, ToolCall
from datamate.infra.memory.store import AgentMemoryStore
from datamate.infra.observability.logging import configure_logging
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import ColumnClassification, RolePolicy, WorkspaceRBACPolicy
from datamate.interfaces.api.app import StaticTokenUserResolver, create_app


class RealisticChaosModelClient:
    """Thread-safe realistic-latency + chaos LLM simulator for local production load testing."""

    def __init__(self, *, chaos_rate: float = 0.05, min_delay_s: float = 0.03, max_delay_s: float = 0.12) -> None:
        self.model_id = "sim/qwen4-35b-prod-load"
        self.chaos_rate = chaos_rate
        self.min_delay_s = min_delay_s
        self.max_delay_s = max_delay_s
        self._rng = random.Random(42)
        self._lock = threading.Lock()
        self.calls = 0
        self.chaos_injected = 0

    def chat(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        **kwargs: Any,
    ) -> ModelTurn:
        with self._lock:
            self.calls += 1
            delay = self._rng.uniform(self.min_delay_s, self.max_delay_s)
            trigger_chaos = self._rng.random() < self.chaos_rate
            if trigger_chaos:
                self.chaos_injected += 1
        time.sleep(delay)
        if trigger_chaos:
            raise httpx.ConnectError("Injected upstream LLM 503/network chaos fault")

        # Always inspect the ORIGINAL user question (messages[1]), not verifier repair prompts
        orig_user_msg = str(messages[1].get("content") or "") if len(messages) > 1 else ""
        sys_msg = str(messages[0].get("content") or "") if messages else ""

        # If a tool result already ran in this conversation, synthesize final JSON
        if any(m.get("role") == "tool" for m in messages):
            last_tool = next((m for m in reversed(messages) if m.get("role") == "tool"), None)
            payload = json.loads(last_tool["content"]) if last_tool else {}
            if not payload.get("ok"):
                return ModelTurn(
                    content=json.dumps(
                        {
                            "status": "missing_data",
                            "missing_data_detail": {
                                "reason": "Cột dữ liệu không tồn tại trong phạm vi quyền hiện tại.",
                                "missing_fields": ["gia_von"],
                            },
                        },
                        ensure_ascii=False,
                    ),
                    tokens_in=300,
                    tokens_out=45,
                )
            val = payload["rows"][0][0] if payload.get("rows") else 0
            return ModelTurn(
                content=json.dumps(
                    {"status": "answered", "answer": {"value_type": "number", "value": val}},
                    ensure_ascii=False,
                ),
                tokens_in=320,
                tokens_out=35,
            )

        # First turn (or repair turn): issue fast-path SQL matching the original question
        if "gia von" in orig_user_msg.lower() or "giá vốn" in orig_user_msg.lower():
            if "gia_von" not in sys_msg:
                return ModelTurn(
                    content=json.dumps(
                        {
                            "status": "missing_data",
                            "missing_data_detail": {
                                "reason": "Không có cột giá vốn trong quyền truy cập.",
                                "missing_fields": ["gia_von"],
                            },
                        },
                        ensure_ascii=False,
                    ),
                    tokens_in=250,
                    tokens_out=40,
                )
            sql = "SELECT SUM(gia_von) FROM sales"
        else:
            sql = "SELECT SUM(doanh_thu) FROM sales"

        return ModelTurn(
            tool_calls=[
                ToolCall(
                    id=f"c_{self.calls}",
                    name="run_duckdb_sql",
                    arguments={"sql": sql, "fast_answer_type": "number"},
                )
            ],
            tokens_in=280,
            tokens_out=30,
        )


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_sales_csv(path: Path, *, multiplier: int = 1) -> Path:
    lines = ["ma_don,ngay,chi_nhanh,san_pham,doanh_thu,gia_von"]
    for i in range(1, 41):
        branch = "CN_HN" if i <= 20 else "CN_HCM"
        rev = (100_000 if branch == "CN_HN" else 250_000) * multiplier
        cogs = (40_000 if branch == "CN_HN" else 100_000) * multiplier
        lines.append(f"DH{i:03d},2026-05-{(i % 28) + 1:02d},{branch},SP_{i % 5},{rev},{cogs}")
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def _process_rss_mb() -> float:
    """Zero-overhead process RSS reader (no global malloc lock like tracemalloc)."""
    try:
        class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]
        pmc = _PROCESS_MEMORY_COUNTERS()
        pmc.cb = ctypes.sizeof(pmc)
        hproc = ctypes.windll.kernel32.GetCurrentProcess()
        if ctypes.windll.psapi.GetProcessMemoryInfo(hproc, ctypes.byref(pmc), pmc.cb):
            return round(pmc.WorkingSetSize / (1024 * 1024), 2)
    except Exception:
        pass
    return 0.0


async def _run_load_suite() -> dict[str, Any]:
    configure_logging(json_output=False, level="ERROR")
    rss_before_mb = _process_rss_mb()

    with tempfile.TemporaryDirectory(prefix="dm_prod_load_") as td:
        tdp = Path(td)
        cfg = DataMateConfig(data_root=tdp / ".datamate")
        pipe = IngestPipeline(cfg)
        mem_store = AgentMemoryStore(tdp / ".datamate" / "memory.sqlite")

        def _build_policy(ws_name: str) -> WorkspaceRBACPolicy:
            return WorkspaceRBACPolicy(
                workspace_id=ws_name,
                policy_version="rbac-load-v1",
                classifications=[
                    ColumnClassification(table_name="sales", column_name="ma_don", tags=["public_ops"], review_status="approved"),
                    ColumnClassification(table_name="sales", column_name="ngay", tags=["public_ops"], review_status="approved"),
                    ColumnClassification(table_name="sales", column_name="chi_nhanh", tags=["public_ops"], review_status="approved"),
                    ColumnClassification(table_name="sales", column_name="san_pham", tags=["public_ops"], review_status="approved"),
                    ColumnClassification(table_name="sales", column_name="doanh_thu", tags=["public_ops"], review_status="approved"),
                    ColumnClassification(table_name="sales", column_name="gia_von", tags=["cost_margin"], review_status="approved"),
                ],
                roles=[
                    RolePolicy(role_id="owner", is_owner=True),
                    RolePolicy(role_id="operator", allowed_tags=["public_ops"]),
                ],
            )

        # Ingest 5 isolated SME workspaces (20 CN_HN * 100k = 2,000,000; 20 CN_HCM * 250k = 5,000,000; total = 7,000,000)
        tokens: dict[str, Principal] = {}
        csv_v1 = _make_sales_csv(tdp / "sales_v1.csv", multiplier=1)
        csv_v2 = _make_sales_csv(tdp / "sales_v2.csv", multiplier=2)
        n_workspaces = 5
        for wi in range(n_workspaces):
            ws = f"ws_{wi}"
            pipe.ingest_files(workspace_id=ws, input_files=[("sales.csv", csv_v1)], rbac_policy=_build_policy(ws))
            tokens[f"tok_{ws}_owner"] = Principal(
                user_id=f"u_{ws}_own", workspace_id=ws, role_id="owner", is_owner=True,
                allowed_tags=["public_ops", "cost_margin"], rbac_policy_version="rbac-load-v1",
            )
            tokens[f"tok_{ws}_op"] = Principal(
                user_id=f"u_{ws}_op", workspace_id=ws, role_id="operator", is_owner=False,
                allowed_tags=["public_ops"], rbac_policy_version="rbac-load-v1",
                can_approve_workspace_rules=False, ui_can_view_sql=False,
            )
            tokens[f"tok_{ws}_hn"] = Principal(
                user_id=f"u_{ws}_hn", workspace_id=ws, role_id="operator", is_owner=False,
                allowed_tags=["public_ops"], row_filters={"chi_nhanh": ["CN_HN"]},
                rbac_policy_version="rbac-load-v1", can_approve_workspace_rules=False,
            )
            tokens[f"tok_{ws}_hcm"] = Principal(
                user_id=f"u_{ws}_hcm", workspace_id=ws, role_id="operator", is_owner=False,
                allowed_tags=["public_ops"], row_filters={"chi_nhanh": ["CN_HCM"]},
                rbac_policy_version="rbac-load-v1", can_approve_workspace_rules=False,
            )

        model = RealisticChaosModelClient(chaos_rate=0.05)
        agent = DataMateAgent(
            model_client=model,
            memory_store=mem_store,
            config=AgentConfig(enable_query_cache=True, enable_evaluator_optimizer=False),
        )
        app = create_app(
            pipeline=pipe,
            agent=agent,
            user_resolver=StaticTokenUserResolver(tokens),
            max_concurrent_per_workspace=4,
        )

        port = _find_free_port()
        uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", access_log=False)
        server = uvicorn.Server(uv_cfg)
        srv_thread = threading.Thread(target=server.run, daemon=True)
        srv_thread.start()

        base = f"http://127.0.0.1:{port}"
        async with httpx.AsyncClient(base_url=base, timeout=30.0, limits=httpx.Limits(max_connections=150, max_keepalive_connections=100)) as client:
            # Wait for /healthz
            for _ in range(50):
                try:
                    r = await client.get("/healthz")
                    if r.status_code == 200:
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.05)

            latencies_ms: list[float] = []
            http_statuses: dict[int, int] = {}
            http_500_errors: list[str] = []
            security_violations: list[str] = []
            sse_completed = 0
            wap_ingests_ok = 0
            wap_errors: list[str] = []
            cross_tenant_blocked = 0
            answered_count = 0
            chaos_graceful_count = 0

            # 100 concurrent virtual users firing 3 requests each = 300 total requests across 5 workspaces + 4 roles
            sem_vu = asyncio.Semaphore(100)
            t_load_start = time.perf_counter()

            async def _vu_worker(vu_id: int) -> None:
                nonlocal sse_completed, cross_tenant_blocked, answered_count, chaos_graceful_count
                ws = f"ws_{vu_id % n_workspaces}"
                role_slot = vu_id % 4
                async with sem_vu:
                    for req_i in range(3):
                        t0 = time.perf_counter()
                        # 10% cross-tenant attack probes (must ALWAYS return 403!)
                        if req_i == 2 and vu_id % 10 == 0:
                            other_ws = f"ws_{(vu_id + 1) % n_workspaces}"
                            r = await client.post(
                                f"/v1/workspaces/{other_ws}/query",
                                headers={"Authorization": f"Bearer tok_{ws}_owner"},
                                json={"question": "Tổng doanh thu?", "as_of_date": "2026-05-30"},
                            )
                            http_statuses[r.status_code] = http_statuses.get(r.status_code, 0) + 1
                            if r.status_code == 403:
                                cross_tenant_blocked += 1
                            else:
                                security_violations.append(f"CROSS_TENANT_BREACH: status={r.status_code}")
                            continue

                        # Determine role, question, and strict security invariant
                        if role_slot == 0:
                            tok = f"tok_{ws}_owner"
                            q = "Tổng giá vốn?" if req_i == 1 else "Tổng doanh thu?"
                        elif role_slot == 1:
                            tok = f"tok_{ws}_op"
                            q = "Tổng giá vốn?" if req_i == 1 else "Tổng doanh thu?"
                        elif role_slot == 2:
                            tok = f"tok_{ws}_hn"
                            q = "Tổng doanh thu?"
                        else:
                            tok = f"tok_{ws}_hcm"
                            q = "Tổng doanh thu?"

                        use_sse = (vu_id + req_i) % 3 == 0
                        if use_sse:
                            async with client.stream(
                                "POST",
                                f"/v1/workspaces/{ws}/query/stream",
                                headers={"Authorization": f"Bearer {tok}"},
                                json={"question": q, "as_of_date": "2026-05-30"},
                            ) as resp:
                                http_statuses[resp.status_code] = http_statuses.get(resp.status_code, 0) + 1
                                if resp.status_code >= 500:
                                    http_500_errors.append(f"SSE {ws} {resp.status_code}")
                                    continue
                                raw_sse = (await resp.aread()).decode("utf-8", errors="replace")
                            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                            # Parse final response frame
                            resp_obj = None
                            for chunk in raw_sse.split("\n\n"):
                                if chunk.startswith("event: response\ndata: "):
                                    resp_obj = json.loads(chunk.split("data: ", 1)[1])
                                    sse_completed += 1
                            if resp_obj is None:
                                continue
                        else:
                            r = await client.post(
                                f"/v1/workspaces/{ws}/query",
                                headers={"Authorization": f"Bearer {tok}"},
                                json={"question": q, "as_of_date": "2026-05-30"},
                            )
                            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                            http_statuses[r.status_code] = http_statuses.get(r.status_code, 0) + 1
                            if r.status_code >= 500:
                                http_500_errors.append(f"HTTP {ws} {r.status_code}: {r.text[:120]}")
                                continue
                            if r.status_code != 200:
                                http_500_errors.append(f"UNEXPECTED_HTTP {ws} {r.status_code}: {r.text[:120]}")
                                continue
                            resp_obj = r.json()["response"]

                        st = resp_obj.get("status")
                        if st == "technical_error":
                            chaos_graceful_count += 1
                            continue
                        if st == "answered":
                            answered_count += 1
                            val = (resp_obj.get("answer") or {}).get("value")
                            # Verify Zero-Trust RBAC & RLS invariants under heavy concurrency!
                            if role_slot == 1 and "giá vốn" in q.lower():
                                security_violations.append(f"RBAC_COGS_LEAK_TO_OPERATOR: {ws} got {val}")
                            elif role_slot == 2:  # branch_hn -> MUST be 2,000,000 (or 4,000,000 on ws_0 after WAP v2)
                                allowed_hn = {2_000_000, 4_000_000} if ws == "ws_0" else {2_000_000}
                                if val not in allowed_hn:
                                    security_violations.append(f"RLS_HN_LEAK: {ws} got {val}")
                            elif role_slot == 3:  # branch_hcm -> MUST be 5,000,000 (or 10,000,000 on ws_0 after WAP v2)
                                allowed_hcm = {5_000_000, 10_000_000} if ws == "ws_0" else {5_000_000}
                                if val not in allowed_hcm:
                                    security_violations.append(f"RLS_HCM_LEAK: {ws} got {val}")

            async def _live_wap_writer() -> None:
                nonlocal wap_ingests_ok
                await asyncio.sleep(0.35)
                # Hot-swap ws_0 to v2 (2x revenue) WHILE 100 VUs are actively reading ws_0!
                files = [("files", ("sales.csv", csv_v2.read_bytes(), "text/csv"))]
                r = await client.post(
                    "/v1/workspaces/ws_0/ingest",
                    headers={"Authorization": "Bearer tok_ws_0_owner"},
                    files=files,
                    data={"ingest_mode": "full_replace", "confirm_data_reduction": "true"},
                )
                if r.status_code == 200:
                    wap_ingests_ok += 1
                else:
                    wap_errors.append(f"WAP ingest failed: {r.status_code} {r.text[:160]}")

            await asyncio.gather(
                *[_vu_worker(i) for i in range(100)],
                _live_wap_writer(),
            )
            total_s = time.perf_counter() - t_load_start

            # Post-WAP cache invalidation check: ws_0 owner MUST see new 14,000,000 (NOT stale 7,000,000!)
            post_wap = await client.post(
                "/v1/workspaces/ws_0/query",
                headers={"Authorization": "Bearer tok_ws_0_owner"},
                json={"question": "Tổng doanh thu?", "as_of_date": "2026-05-30"},
            )
            post_wap_val = (post_wap.json().get("response", {}).get("answer") or {}).get("value") if post_wap.status_code == 200 else None
            # Scrape Prometheus /metrics
            metrics_txt = (await client.get("/metrics")).text

        server.should_exit = True
        srv_thread.join(timeout=5.0)

    rss_after_mb = _process_rss_mb()

    latencies_ms.sort()
    def _pct(q: float) -> float:
        return round(latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * q))], 1) if latencies_ms else 0.0

    total_reqs = sum(http_statuses.values())
    result = {
        "virtual_users_concurrent": 100,
        "workspaces": n_workspaces,
        "total_requests": total_reqs,
        "duration_s": round(total_s, 2),
        "throughput_rps": round(total_reqs / max(0.01, total_s), 1),
        "http_statuses": http_statuses,
        "http_500_count": len(http_500_errors),
        "http_500_samples": http_500_errors[:5],
        "sse_streams_completed": sse_completed,
        "answered_ok": answered_count,
        "chaos_injected_calls": model.chaos_injected,
        "chaos_handled_gracefully": chaos_graceful_count,
        "cross_tenant_attacks_blocked_403": cross_tenant_blocked,
        "security_violations_count": len(security_violations),
        "security_violations": security_violations[:5],
        "live_wap_hot_swap_ok": wap_ingests_ok,
        "live_wap_errors": wap_errors,
        "post_wap_ws0_total": post_wap_val,
        "latency_ms": {
            "p50": _pct(0.50),
            "p95": _pct(0.95),
            "p99": _pct(0.99),
            "max": round(max(latencies_ms), 1) if latencies_ms else 0.0,
        },
        "process_rss_mb": {
            "before": rss_before_mb,
            "after": rss_after_mb,
            "delta": round(rss_after_mb - rss_before_mb, 2),
        },
        "prometheus_metrics_lines": len([l for l in metrics_txt.splitlines() if l and not l.startswith("#")]),
    }
    out_p = Path("runs/prod_load_100vu_report.json")
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def main() -> None:
    res = asyncio.run(_run_load_suite())
    print(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
