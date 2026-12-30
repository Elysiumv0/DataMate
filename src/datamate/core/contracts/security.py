"""Security Principal, 4-Dimensional UsageLimits, and Streaming AgentEvent contracts."""

from __future__ import annotations

import time
from typing import Any, Literal

from pydantic import BaseModel, Field


class Principal(BaseModel):
    """Authenticated caller identity flowing through API -> Agent -> ToolBelt -> Sandbox -> Cache."""

    user_id: str
    workspace_id: str
    role_id: str = Field(default="owner", description="RBAC role id matching roles/<role_id>.duckdb")
    rbac_policy_version: str = Field(default="rbac-v0")
    allowed_tags: list[str] = Field(default_factory=list, description="Approved TBAC tags for this role (empty if is_owner)")
    is_owner: bool = Field(default=True)
    row_filters: dict[str, list[str]] = Field(
        default_factory=dict,
        description="Optional Row-Level Security filters (e.g. {'chi_nhanh': ['CN_HN']}) enforced via detached :memory: DB",
    )
    can_approve_workspace_rules: bool = Field(
        default=True,
        description="Only owners/admins may persist clarifications into workspace-level WorkspaceProfile",
    )
    ui_can_view_sql: bool = Field(
        default=True,
        description="Controls whether raw SQL/Python evidence is returned in API responses (always logged in audit trace)",
    )
    allow_python_sandbox: bool = Field(
        default=True,
        description="Whether this principal is permitted to invoke run_python_sandbox",
    )

    def can_access_tags(self, required_tags: list[str]) -> bool:
        """Zero-Trust tag check (default-deny for non-owners)."""
        if self.is_owner:
            return True
        if not required_tags:
            return False
        allowed = set(self.allowed_tags)
        return all(t in allowed for t in required_tags)


class UsageLimits(BaseModel):
    """4-dimensional hard execution caps preventing runaway loops, token blowups, and latency spikes."""

    max_llm_calls: int = Field(default=8, ge=1, le=20)
    max_tool_calls: int = Field(default=12, ge=1, le=30)
    max_verifier_repairs: int = Field(default=2, ge=0, le=4)
    max_total_tokens: int = Field(default=96_000, ge=500, le=250_000)
    wall_timeout_s: float = Field(default=180.0, ge=2.0, le=600.0)


class AgentEvent(BaseModel):
    """Structured event emitted during Agent execution for SSE streaming and audit trails."""

    event_type: Literal[
        "status",
        "tool_start",
        "tool_result",
        "clarification",
        "final",
        "error",
    ]
    trace_id: str
    data: dict[str, Any] = Field(default_factory=dict)
    timestamp_ms: int = Field(default_factory=lambda: int(time.time() * 1000))
