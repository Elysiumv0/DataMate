"""Production & Local Demo Server Entrypoint (FastAPI + SSE + Auth + Async Queue + Connectors + Web UI).

Run locally with seeded SME demo data:
    python -m datamate.interfaces.api.server --demo --port 8080
"""

from __future__ import annotations

import argparse
import os
import tempfile
from pathlib import Path

import uvicorn

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.core.config import DataMateConfig
from datamate.core.contracts.security import Principal
from datamate.infra.auth.service import AuthService, CompositeUserResolver, JWTUserResolver
from datamate.infra.llm.client import ModelClient, OpenAICompatibleModelClient
from datamate.infra.memory.store import AgentMemoryStore, DashboardPin
from datamate.infra.observability.logging import configure_logging
from datamate.infra.observability.tracing import configure_otel_tracing
from datamate.infra.storage import build_catalog_store, build_object_store
from datamate.ingestion.connectors.manager import ConnectorManager
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.queue import AsyncIngestQueue
from datamate.ingestion.rbac import ColumnClassification, RolePolicy, WorkspaceRBACPolicy
from datamate.interfaces.api.app import StaticTokenUserResolver, create_app


def _seed_demo_workspace(pipeline: IngestPipeline, auth_service: AuthService, mem_store: AgentMemoryStore) -> None:
    """Idempotently seed a realistic multi-branch Vietnamese SME demo workspace with RBAC, RLS & real login accounts."""
    auth_service.ensure_seed_account(
        workspace_id="demo_shop",
        workspace_name="Cà Phê Phố (Demo)",
        email="owner@demo.local",
        password="datamate123",
        display_name="Nguyễn Minh (Chủ cửa hàng)",
        role_id="owner",
        is_owner=True,
        allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
        can_approve_workspace_rules=True,
        ui_can_view_sql=True,
    )
    auth_service.ensure_seed_account(
        workspace_id="demo_shop",
        workspace_name="Cà Phê Phố (Demo)",
        email="staff@demo.local",
        password="datamate123",
        display_name="Trần Lan (Nhân viên bán hàng)",
        role_id="operator",
        is_owner=False,
        allowed_tags=["public_ops"],
        can_approve_workspace_rules=False,
        ui_can_view_sql=False,
    )
    auth_service.ensure_seed_account(
        workspace_id="demo_shop",
        workspace_name="Cà Phê Phố (Demo)",
        email="hn@demo.local",
        password="datamate123",
        display_name="Lê Hùng (Quản lý CN Hà Nội)",
        role_id="operator",
        is_owner=False,
        allowed_tags=["public_ops"],
        row_filters={"chi_nhanh": ["CN_HN"]},
        can_approve_workspace_rules=False,
        ui_can_view_sql=False,
    )

    if pipeline.catalog_store.get_active_snapshot("demo_shop") is not None:
        return
    with tempfile.TemporaryDirectory(prefix="dm_demo_seed_") as td:
        csv_p = Path(td) / "ban_hang.csv"
        csv_p.write_text(
            "\n".join(
                [
                    "ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,gia_von",
                    "DH001,2026-01-05,CN_HN,Cà phê sữa (M),10,500000,200000",
                    "DH002,2026-01-12,CN_HN,Trà đào cam sả (M),8,400000,150000",
                    "DH003,2026-01-18,CN_HCM,Cà phê sữa (M),15,750000,300000",
                    "DH004,2026-01-24,CN_HCM,Trà sữa trân châu (M),12,600000,240000",
                    "DH005,2026-02-04,CN_HN,Cà phê sữa (M),4,200000,80000",
                    "DH006,2026-02-11,CN_HN,Trà đào cam sả (M),7,350000,130000",
                    "DH007,2026-02-17,CN_HCM,Cà phê sữa (M),6,300000,120000",
                    "DH008,2026-02-23,CN_HCM,Trà sữa trân châu (M),10,500000,200000",
                ]
            ),
            encoding="utf-8",
        )
        policy = WorkspaceRBACPolicy(
            workspace_id="demo_shop",
            policy_version="rbac-demo-v1",
            classifications=[
                ColumnClassification(table_name="ban_hang", column_name="ma_don", tags=["public_ops"], review_status="approved"),
                ColumnClassification(table_name="ban_hang", column_name="ngay", tags=["public_ops"], review_status="approved"),
                ColumnClassification(table_name="ban_hang", column_name="chi_nhanh", tags=["public_ops"], review_status="approved"),
                ColumnClassification(table_name="ban_hang", column_name="san_pham", tags=["public_ops"], review_status="approved"),
                ColumnClassification(table_name="ban_hang", column_name="so_luong", tags=["public_ops"], review_status="approved"),
                ColumnClassification(table_name="ban_hang", column_name="doanh_thu", tags=["public_ops"], review_status="approved"),
                ColumnClassification(table_name="ban_hang", column_name="gia_von", tags=["financial_sensitive"], review_status="approved"),
            ],
            roles=[
                RolePolicy(role_id="owner", is_owner=True, allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"]),
                RolePolicy(role_id="analyst", is_owner=False, allowed_tags=["public_ops", "financial_sensitive"]),
                RolePolicy(role_id="operator", is_owner=False, allowed_tags=["public_ops"]),
            ],
        )
        pipeline.ingest_files(
            workspace_id="demo_shop",
            input_files=[("ban_hang.csv", csv_p)],
            rbac_policy=policy,
        )
    if not mem_store.list_dashboard_pins("demo_shop"):
        mem_store.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_demo_rev_branch",
                workspace_id="demo_shop",
                created_by="system",
                title="Doanh thu theo chi nhánh",
                question="Tổng doanh thu theo từng chi nhánh",
                verified_sql="SELECT chi_nhanh, SUM(doanh_thu) AS tong_doanh_thu FROM ban_hang GROUP BY chi_nhanh ORDER BY tong_doanh_thu DESC",
                chart_type="bar",
                unit="VND",
            )
        )
        mem_store.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_demo_gross_margin",
                workspace_id="demo_shop",
                created_by="system",
                title="Lợi nhuận gộp theo sản phẩm (Chỉ Owner/Analyst)",
                question="Tổng lợi nhuận gộp theo sản phẩm",
                verified_sql="SELECT san_pham, SUM(doanh_thu - gia_von) AS lai_gop FROM ban_hang GROUP BY san_pham ORDER BY lai_gop DESC",
                chart_type="table",
                unit="VND",
            )
        )


def build_runtime_app(*, demo: bool = False, model_client: ModelClient | None = None):
    configure_logging(json_output=not demo, level=os.environ.get("DATAMATE_LOG_LEVEL", "INFO"))
    cfg = DataMateConfig.from_env()
    if os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        configure_otel_tracing(service_name="datamate-api")

    obj_store = build_object_store(cfg)
    cat_store = build_catalog_store(cfg)
    pipeline = IngestPipeline(config=cfg, object_store=obj_store, catalog_store=cat_store)
    mem_store = AgentMemoryStore(cfg.data_root / "memory.sqlite")
    auth_service = AuthService(cfg.data_root / "auth.sqlite")
    redis_url = os.environ.get("DATAMATE_REDIS_URL", "").strip()
    if redis_url:
        from datamate.ingestion.redis_queue import RedisIngestQueue

        ingest_queue = RedisIngestQueue.from_url(pipeline=pipeline, redis_url=redis_url)
    else:
        ingest_queue = AsyncIngestQueue(pipeline, max_workers=int(os.environ.get("DATAMATE_INGEST_WORKERS", "2")))
    connector_manager = ConnectorManager(cfg.data_root / "connectors.sqlite", ingest_queue)
    connector_manager.start_background_scheduler(poll_seconds=60.0)

    if demo:
        _seed_demo_workspace(pipeline, auth_service, mem_store)

    client: ModelClient = model_client or OpenAICompatibleModelClient(cfg.model)
    agent = DataMateAgent(
        model_client=client,
        memory_store=mem_store,
        config=AgentConfig(enable_query_cache=True, enable_evaluator_optimizer=False),
    )

    jwt_resolver = JWTUserResolver(auth_service, catalog_store=cat_store)
    resolvers: list = [jwt_resolver]
    if demo or os.environ.get("DATAMATE_OWNER_TOKEN"):
        tokens = {
            os.environ.get("DATAMATE_OWNER_TOKEN", "demo-owner-token"): Principal(
                user_id="u_owner",
                workspace_id="demo_shop",
                role_id="owner",
                is_owner=True,
                allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
                rbac_policy_version="rbac-demo-v1",
                can_approve_workspace_rules=True,
                ui_can_view_sql=True,
            ),
            os.environ.get("DATAMATE_OPERATOR_TOKEN", "demo-staff-token"): Principal(
                user_id="u_staff",
                workspace_id="demo_shop",
                role_id="operator",
                is_owner=False,
                allowed_tags=["public_ops"],
                rbac_policy_version="rbac-demo-v1",
                can_approve_workspace_rules=False,
                ui_can_view_sql=False,
            ),
            os.environ.get("DATAMATE_BRANCH_HN_TOKEN", "demo-hn-token"): Principal(
                user_id="u_branch_hn",
                workspace_id="demo_shop",
                role_id="operator",
                is_owner=False,
                allowed_tags=["public_ops"],
                row_filters={"chi_nhanh": ["CN_HN"]},
                rbac_policy_version="rbac-demo-v1",
                can_approve_workspace_rules=False,
                ui_can_view_sql=False,
            ),
        }
        resolvers.append(StaticTokenUserResolver(tokens))

    ui_presets = (
        [
            {"label": "Chủ cửa hàng (Demo Shop)", "email": "owner@demo.local", "password": "datamate123", "workspace_id": "demo_shop"},
            {"label": "Nhân viên bán hàng (Demo Shop)", "email": "staff@demo.local", "password": "datamate123", "workspace_id": "demo_shop"},
            {"label": "Quản lý CN Hà Nội (RLS)", "email": "hn@demo.local", "password": "datamate123", "workspace_id": "demo_shop"},
        ]
        if demo
        else []
    )
    if demo and cat_store.get_active_snapshot("retail_500k") is not None:
        ui_presets.extend(
            [
                {"label": "Owner — UCI Online Retail (541k dòng thật)", "email": "owner@retail.local", "password": "datamate123", "workspace_id": "retail_500k"},
                {"label": "UK Manager — Online Retail (RLS UK)", "email": "uk@retail.local", "password": "datamate123", "workspace_id": "retail_500k"},
            ]
        )
    if demo and cat_store.get_active_snapshot("northwind_erp") is not None:
        ui_presets.append(
            {"label": "Owner — Northwind ERP (Multi-Table SQLite)", "email": "owner@northwind.local", "password": "datamate123", "workspace_id": "northwind_erp"}
        )
    return create_app(
        pipeline=pipeline,
        agent=agent,
        user_resolver=CompositeUserResolver(resolvers),
        max_concurrent_per_workspace=int(os.environ.get("DATAMATE_MAX_CONCURRENT_PER_WS", "4")),
        ui_presets=ui_presets,
        default_as_of_date="2026-02-28" if demo else None,
        auth_service=auth_service,
        ingest_queue=ingest_queue,
        connector_manager=connector_manager,
    )


def create_production_app():
    """ASGI factory entrypoint for `uvicorn datamate.interfaces.api.server:create_production_app --factory`."""
    return build_runtime_app(demo=os.environ.get("DATAMATE_DEMO_MODE", "false").lower() == "true")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run DataMate Production / Demo FastAPI + SSE + Web UI server.")
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    parser.add_argument("--demo", action="store_true", help="Seed demo_shop workspace with Owner/Staff/RLS presets.")
    args = parser.parse_args()

    app = build_runtime_app(demo=args.demo)
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
