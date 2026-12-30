# DataMate — Analytical AI Agent & Multi-Layer Evaluation Harness

[![CI](https://github.com/Elysiumv0/DataMate/actions/workflows/ci.yml/badge.svg)](https://github.com/Elysiumv0/DataMate/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)
![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)

A self-hosted analytical AI agent for tabular business data (CSV, multi-sheet Excel, SQLite) built around **execution-grounded verification**, **engine-level RBAC/RLS isolation**, **compile-once anomaly monitoring**, and a **4-layer agent evaluation harness**.

## Architecture

```mermaid
flowchart LR
    U[User / Connector Sync] --> ING[Medallion Ingest<br/>Bronze -> Silver/Quarantine -> Gold]
    ING -->|WAP Atomic Publish| SNAP[(Versioned Snapshot<br/>Per-Role DuckDB Files)]
    ING -->|Post-Ingest Hook| WD[Statistical Watchdog ~105ms<br/>& Compile-Once NL Monitors]
    WD -->|Violation Only| AG

    Q[User Query] --> AG[Bounded FSM Agent<br/>DuckDB SQL + Python Sandbox]
    AG --> RLS[Detached In-Memory RLS<br/>+ SQL/Python AST Guards]
    RLS --> SNAP
    AG --> VER[Deterministic Claim-Level<br/>& Currency Verifier]
    VER --> RES[Grounded Response + Evidence]
    VER -.->|Async Non-Blocking| OE[Online Eval & Regression Capture]
```

## Key Engineering Components

- **Bounded Analytical Agent (`src/datamate/agent/`):** Tool-using FSM over read-only DuckDB SQL and stateful Python (`pandas`/`numpy`) sandboxes with semantic schema compaction, snapshot-scoped query caching, and adaptive repair loops.
- **Deterministic Claim-Level Verifier (`src/datamate/agent/guardrails/verifier.py`):** Verifies that cited evidence IDs, numeric claims (including derived ratios/deltas), date coverage, and currency units are grounded in executed tool results rather than trusting LLM prose.
- **Proactive Watchdog & Compile-Once NL Monitors (`src/datamate/agent/watchdog/`):** Runs schema-agnostic statistical scans (`~105 ms`, zero LLM cost) after every ingest/sync and compiles natural-language alert rules once into AST-validated DuckDB SQL (`24–70 ms`/sync), escalating to multi-step root-cause agent investigations (with outlier-excluded baselines) only when triggered.
- **Engine-Level Multi-Tenant Isolation (`src/datamate/ingestion/rbac.py`, `sandbox.py`):** Physical per-role DuckDB materialization (fail-closed column TBAC), detached in-memory RLS sandboxes (`DETACH` + `enable_external_access=false`), SQLGlot read-only AST guards, and hard query interrupts (`8s`).
- **4-Layer Agent Evaluation (`evals/agent_eval/`, `evals/harness/`):** Scores Outcome, Tool Trajectory, Multi-Turn Thread state, and Ops SLO using deterministic code graders, a calibrated LLM-as-a-Judge, human review queue exports, and online production failure-to-regression capture.

## Evaluation Highlights (Dev Benchmarks)

Metrics below are measured on a stratified multi-business SME dev benchmark (`Qwen4-35B-A3B`, same model before/after DE + Agent upgrades) and public datasets (`541k`-row UCI Online Retail + `625k`-row Northwind SQLite ERP):

| Dimension | Baseline (`de-v0.2.0`) | Current (`de-v0.2.1` + `agent-v0.9+`) |
|---|---:|---:|
| Stratified Dev `pass@1` | `70.0%` | `83.0%` (+13.0 pts) |
| Selective Accuracy (w/ tolerance) | `74.1%` | `81.8%` |
| Missing-Data Recall / Precision | `83.3% / 62.5%` | `91.7% / 100.0%` |
| Weighted Severity Error | `0.445` | `0.310` (-30.3%) |
| Avg LLM Calls / Query | `2.84` | `2.30` (-11.4% tokens) |
| 541k-Row RLS Dashboard Batch (3 pins) | `1,600 ms` | `517 ms` (3.1x faster) |

## Repository Layout

```text
DataMate/
├── .github/workflows/ci.yml   # Automated Pytest + React/TS build CI
├── src/datamate/
│   ├── core/                  # Config, contracts, text utilities
│   ├── infra/                 # Storage (Local/S3), Catalog (SQLite/Postgres), LLM client, Auth, Memory, Online Eval
│   ├── ingestion/             # Medallion pipeline, empirical upsert merge, RBAC DB builder, async queue, connectors
│   ├── agent/                 # FSM orchestrator, context builder, sandboxes, AST/claim verifiers, Watchdog & Monitors
│   └── interfaces/            # CLI & FastAPI + SSE API
├── web/                       # React 18 + TypeScript + Vite + Recharts UI
├── evals/                     # Benchmark harness, ablations, adversarial & 4-layer agent eval suite
├── tests/                     # Unit, integration & E2E tests (81 tests)
└── docs/                      # Architecture blueprints & design docs
```

## Quickstart

```bash
# 1. Install Python package & dev tools
python -m venv .venv
source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

# 2. Run automated test suite (no external LLM key required)
pytest -q

# 3. Build UI & start local demo server
cd web && npm install && npm run build && cd ..
python -m datamate.interfaces.api.server --demo --port 8080
```

Configure an OpenAI-compatible LLM endpoint via environment variables (see `.env.example`).

## Running Evaluations

```bash
# 4-layer live agent evaluation (Outcome, Trajectory, Multi-Turn Thread, Ops SLO + Calibrated Judge)
python -m evals.agent_eval.runner \
  --base-url http://127.0.0.1:8080 \
  --dataset evals/agent_eval/dataset_v1.json \
  --output-dir runs/agent_eval_v1

# Multi-business offline benchmark runner
python evals/run_colab_eval.py \
  --train-zip /path/to/train.zip \
  --split-manifest evals/splits/train_split_v1.json \
  --split holdout \
  --base-url <OPENAI_COMPAT_BASE_URL> \
  --model <MODEL_ID> \
  --output-dir runs/holdout_eval
```

## Scope & Known Limitations

DataMate is currently engineered as a **single-node, production-shaped reference system** rather than a horizontally scaled multi-region SaaS. Known gaps before multi-tenant public launch:

- **Single-node execution:** In-process `AsyncIngestQueue` (`ThreadPoolExecutor`) and embedded DuckDB/SQLite WAL scale well for tens of SME workspaces on one VM, but multi-replica deployment requires moving the job queue to an external broker (Redis/Celery or Cloud Tasks) alongside PostgreSQL + S3/MinIO (storage/catalog interfaces are already abstracted).
- **Auth hardening:** Uses `scrypt` + HS256 JWT with live DB membership checks, but lacks refresh-token rotation, HttpOnly cookie transport, email verification, and OIDC/SSO.
- **Evaluation scale:** Core regressions were iterated on a 100-case stratified dev slice; running the locked 553-question holdout split (`evals/splits/train_split_v1.json`) and public benchmarks (e.g., BIRD Mini-Dev) is the next milestone.
- **Ops lifecycle:** SQL migrations are versioned under `migrations/`, but automated migration runners (Alembic), scheduled backup-restore drills, and multi-provider LLM fallback routing are not yet wired.
