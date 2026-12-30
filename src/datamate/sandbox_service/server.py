"""Standalone OS-Isolated Python Analytical Sandbox Microservice.

Designed to run in a hardened container separated from the API plane:
- Zero outbound internet access (internal bridge only, no default route / --network=none sidecar)
- Read-only root filesystem (`read_only: true`) + bounded tmpfs `/tmp`
- `cap_drop: [ALL]`, `no-new-privileges:true`, strict cgroups `mem_limit` / `cpus` / `pids_limit`
- Zero LLM API keys, zero Postgres DSN, zero S3 credentials; mounts object_store `:ro` only.
"""

from __future__ import annotations

import hmac
import os
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from datamate.agent.tools.sandbox import execute_python_sandbox


class SandboxExecRequest(BaseModel):
    db_path: str = Field(min_length=1, max_length=1000)
    code: str = Field(min_length=1, max_length=25000)
    as_of_date: str = Field(default="2026-12-31", max_length=32)
    timeout_s: float = Field(default=15.0, ge=1.0, le=30.0)
    row_filters: dict[str, list[str]] = Field(default_factory=dict)
    state_dir: str | None = Field(default=None, max_length=1000)


def create_sandbox_app(
    *,
    allowed_data_root: Path | None = None,
    shared_token: str | None = None,
) -> FastAPI:
    root = (allowed_data_root or Path(os.getenv("DATAMATE_SANDBOX_DATA_ROOT", "/app/.datamate"))).resolve()
    token = shared_token if shared_token is not None else os.getenv("DATAMATE_SANDBOX_TOKEN", "").strip()

    app = FastAPI(title="DataMate Isolated Python Sandbox", version="1.0.0", docs_url=None, redoc_url=None)

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "mode": "isolated_python_sandbox"}

    @app.post("/v1/execute")
    def execute_code(
        body: SandboxExecRequest,
        x_sandbox_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if token:
            if not x_sandbox_token or not hmac.compare_digest(x_sandbox_token, token):
                raise HTTPException(status_code=401, detail="Invalid sandbox token.")

        target_db = Path(body.db_path).resolve()
        try:
            target_db.relative_to(root)
        except ValueError as exc:
            raise HTTPException(
                status_code=403,
                detail="Forbidden: db_path is outside allowed read-only sandbox data root.",
            ) from exc

        if not target_db.exists() or target_db.suffix.lower() != ".duckdb":
            raise HTTPException(status_code=404, detail="Target DuckDB snapshot not found.")

        state_p: Path | None = None
        if body.state_dir:
            cand = Path(body.state_dir).resolve()
            tmp_root = Path(os.getenv("DATAMATE_SANDBOX_STATE_ROOT", "/tmp/datamate_state")).resolve()
            try:
                cand.relative_to(tmp_root)
                state_p = cand
            except ValueError:
                state_p = None

        # Execute strictly via local hardened subprocess inside THIS isolated container
        res = execute_python_sandbox(
            target_db,
            body.code,
            as_of_date=body.as_of_date,
            timeout_s=body.timeout_s,
            row_filters=(body.row_filters or None),
            state_dir=state_p,
            _force_local=True,
        )
        return {
            "ok": res.ok,
            "stdout": res.stdout,
            "result_value": res.result_value,
            "charts": res.charts,
            "saved_vars": res.saved_vars,
            "error": res.error,
        }

    return app


def main() -> None:
    app = create_sandbox_app()
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("SANDBOX_PORT", "8090")))


if __name__ == "__main__":
    main()
