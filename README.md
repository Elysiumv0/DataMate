# DataMate — Analytical AI Agent & Multi-Layer Evaluation Harness

Self-hosted analytical AI agent for tabular business data (CSV, multi-sheet Excel, SQLite) with Medallion data engineering, zero-trust RBAC/RLS sandboxing, proactive anomaly monitoring, and a 4-layer agent evaluation suite.

## Core Architecture

- **Analytical Agent (`src/datamate/agent/`):** Bounded FSM orchestrator combining read-only DuckDB SQL and stateful Python (`pandas`/`numpy`) sandbox tools, semantic context compaction, query caching, and deterministic claim-level verification (including currency hygiene and execution-grounded ratio checks).
- **Proactive Watchdog & Compile-Once NL Monitors (`src/datamate/agent/watchdog/`):** Post-ingest async hook runs schema-agnostic statistical anomaly scans and compiles natural-language alert rules once into AST-validated DuckDB SQL, escalating to multi-step root-cause investigations (with outlier-excluded baselines) only on violations.
- **Medallion Data Pipeline (`src/datamate/ingestion/`):** Idempotent Bronze → Silver/Quarantine → Gold DuckDB snapshots with Write-Audit-Publish (WAP) rollback, empirical business-key upsert merge, multi-table carry-forward, data-drop guards, and per-workspace async job locking.
- **Engine-Level Multi-Tenant Isolation:** Physical per-role DuckDB materialization (fail-closed column TBAC), detached in-memory RLS connections (`DETACH` + `enable_external_access=false`), SQLGlot read-only AST validation, Python AST import guards, and hard query interrupts.
- **Multi-Layer Agent Evaluation (`evals/agent_eval/`, `evals/harness/`):** Evaluates Outcome, Tool Trajectory, Multi-Turn Thread state, and Ops SLO using deterministic code graders, a calibrated LLM-as-a-Judge, human review queue exports, and non-blocking online production trace capture (`src/datamate/infra/observability/online_eval.py`).

## Repository Structure

```text
DataMate/
├── src/datamate/
│   ├── core/          # Config, shared data & response contracts, text utilities
│   ├── infra/         # Storage (Local/S3), Catalog (SQLite/Postgres), LLM client, Auth, Memory, Online Eval
│   ├── ingestion/     # Medallion pipeline, empirical merge/upsert, RBAC materializer, async queue, connectors
│   ├── agent/         # FSM orchestrator, context builder, DuckDB/Python sandboxes, verifiers, Watchdog & NL Monitors
│   └── interfaces/    # CLI & FastAPI + SSE API
├── web/               # React 18 + TypeScript + Vite + Recharts UI
├── evals/             # Offline benchmark harness, ablations, and 4-layer agent evaluation suite
├── tests/             # Unit, integration, and end-to-end test suites (81 tests)
└── docs/              # Architecture specs & ADRs
```

## Quickstart

```bash
# 1. Install Python package (editable) & dev dependencies
python -m venv .venv
.venv/Scripts/activate      # Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# 2. Run automated test suite (no external LLM key required)
pytest -q

# 3. Build frontend SPA & run local demo server
cd web && npm install && npm run build && cd ..
python -m datamate.interfaces.api.server --demo --port 8080
```

Configure an OpenAI-compatible LLM endpoint (vLLM, Ollama, NVIDIA NIM, or Gemini OpenAI-compat) via environment variables (see `.env.example`):

```bash
DATAMATE_LLM_BASE_URL=http://localhost:8000/v1
DATAMATE_LLM_MODEL=qwen/qwen4-35b-a3b
DATAMATE_LLM_API_KEY=your-api-key
```

## Running Evaluations

```bash
# 4-layer live agent evaluation (Outcome, Trajectory, Multi-Turn Thread, Ops SLO + Calibrated Judge)
python -m evals.agent_eval.runner \
  --base-url http://127.0.0.1:8080 \
  --dataset evals/agent_eval/dataset_v1.json \
  --output-dir runs/agent_eval_v1

# Stratified multi-business offline benchmark
python evals/run_colab_eval.py \
  --train-zip /path/to/train.zip \
  --split-manifest evals/splits/train_split_v1.json \
  --split holdout \
  --base-url http://localhost:8000/v1 \
  --model qwen/qwen4-35b-a3b \
  --output-dir runs/holdout_eval
```
