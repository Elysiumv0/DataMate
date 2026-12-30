"""5-Stage Hybrid Agentic FSM Orchestrator (Triage -> Ground -> Compute -> Verify -> Format)."""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import re
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Literal

from pydantic import BaseModel, Field

from datamate.infra.llm.client import ModelClient
from datamate.infra.memory.cache import DeterministicQueryCache
from datamate.infra.memory.store import (
    AgentMemoryStore,
    ExecutionCheckpoint,
    PendingClarification,
    TurnRecord,
    WorkspaceProfile,
)
from datamate.infra.observability.metrics import get_metrics
from datamate.infra.storage.catalog_store import CatalogStore
from datamate.infra.storage.object_store import ObjectStore
from datamate.agent.context.builder import build_compact_context_card, compact_business_rules
from datamate.agent.context.value_linker import build_prequery_value_links
from datamate.agent.context.prompts import (
    FINAL_SYNTHESIS_PROMPT,
    PROMPT_VERSION,
    SEMANTIC_PREFLIGHT_PROMPT,
    SYSTEM_PROMPT,
)
from datamate.agent.context.recipes import retrieve_trusted_assets_context
from datamate.agent.context.semantic_contract import render_workspace_semantic_contract
from datamate.agent.guardrails.evaluator import evaluate_candidate_answer, should_invoke_evaluator
from datamate.agent.guardrails.sql_critic import audit_sql_semantics
from datamate.agent.guardrails.verifier import (
    detect_allowed_currencies,
    extract_observed_numbers,
    verify_candidate_response,
)
from datamate.agent.orchestrator.triage import load_workspace_capabilities
from datamate.agent.tools.registry import WorkspaceToolBelt
from datamate.agent.tools.time_resolver import SolarLunarCalendar, format_as_of_context
from datamate.core.contracts.data import SnapshotManifest
from datamate.core.contracts.response import (
    AgentResponse,
    AnalyticalReport,
    ClarificationRequest,
    EvidenceItem,
    EvidencePayload,
    ExecutionTrace,
    MissingDataDetail,
    PeriodWindow,
    ResponseStatus,
    TypedAnswer,
    VersionStamp,
)
from datamate.core.contracts.security import AgentEvent, Principal, UsageLimits
from datamate.infra.observability.tracing import TraceRecorder

_JSON_BLOCK_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)


class AgentConfig(BaseModel):
    max_steps: int = Field(default=10, ge=1, le=20)
    max_llm_calls: int = Field(default=9, ge=1, le=18)
    max_verifier_repairs: int = Field(default=2, ge=0, le=3)
    temperature: float = Field(default=0.0)
    max_tokens: int = Field(default=4096)
    prompt_version: str = Field(default=PROMPT_VERSION)
    enable_semantic_sql_critic: bool = Field(default=True)
    enable_evaluator_optimizer: bool = Field(default=False)
    max_evaluator_revisions: int = Field(default=1, ge=0, le=2)
    enable_query_cache: bool = Field(default=True)
    adaptive_thinking_on_retry: bool = Field(default=True)
    force_thinking: bool = Field(default=False)
    business_rules_max_chars: int | None = Field(default=2200)
    usage_limits: UsageLimits | None = Field(default=None)
    recent_turns_limit: int = Field(default=5, ge=0, le=10)

    def effective_limits(self) -> UsageLimits:
        if self.usage_limits is not None:
            return self.usage_limits
        return UsageLimits(
            max_llm_calls=self.max_llm_calls,
            max_tool_calls=max(12, self.max_steps * 2),
            max_verifier_repairs=self.max_verifier_repairs,
        )


def _format_recent_turns_context(turns: list[TurnRecord], session_rules: list[str]) -> str:
    """Render Tool-Result-Cleared compacted conversation history, recent verified SQL, & session rules."""
    lines: list[str] = []
    if session_rules:
        lines.append("=== SESSION CLARIFICATIONS (APPLIED FOR THIS CONVERSATION) ===")
        for r in session_rules:
            lines.append(f"- {r}")
    if turns:
        lines.append("=== RECENT CONVERSATION HISTORY (COMPACTED, NO RAW ROWS) ===")
        sql_cutoff_idx = max(0, len(turns) - 2)
        for idx, t in enumerate(turns):
            period_part = f" | period={t.resolved_period}" if t.resolved_period else ""
            tables_part = f" | tables={','.join(t.tables_used)}" if t.tables_used else ""
            lines.append(
                f"Turn {t.turn_index}: Q={t.question!r} -> [{t.status}{period_part}{tables_part}] {t.answer_summary}"
            )
            if idx >= sql_cutoff_idx and t.verified_sql:
                compact_sql = " ".join(t.verified_sql.split())[:260]
                lines.append(f"  verified_sql: {compact_sql}")
    return "\n".join(lines)


def _summarize_response_for_turn(resp: AgentResponse) -> str:
    if resp.status == ResponseStatus.ANSWERED:
        if resp.answer is not None:
            val = resp.answer.formatted or resp.answer.value
            unit = f" {resp.answer.unit}" if resp.answer.unit else ""
            return f"{val}{unit}"[:400]
        if resp.analysis is not None:
            return resp.analysis.executive_summary[:400]
    if resp.status == ResponseStatus.MISSING_DATA and resp.missing_data_detail:
        return f"Thiếu dữ liệu: {resp.missing_data_detail.reason}"[:400]
    if resp.status == ResponseStatus.CLARIFICATION_REQUIRED and resp.clarification:
        return f"Cần làm rõ: {resp.clarification.reason}"[:400]
    return resp.status.value


def _sanitize_untrusted_text(text: str, max_chars: int = 2500) -> str:
    """Prevent untrusted shop files from breaking out of <untrusted_data> framing tags."""
    cleaned = text.replace("</untrusted_data>", "[/untrusted_data]").replace("<untrusted_data", "[untrusted_data")
    return cleaned[:max_chars]


def _extract_json_object(text: str | None) -> dict[str, Any] | None:
    if not text:
        return None
    m = _JSON_BLOCK_RE.search(text)
    cand = m.group(1) if m else text.strip()
    try:
        obj = json.loads(cand)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        # Fallback: locate outermost {...}
        start = cand.find("{")
        end = cand.rfind("}")
        if start != -1 and end > start:
            try:
                obj = json.loads(cand[start : end + 1])
                return obj if isinstance(obj, dict) else None
            except json.JSONDecodeError:
                return None
    return None


class DataMateAgent:
    """Self-hosted Production Analytical Agent with bounded FSM, 5 controlled tools, and Verifier."""

    def __init__(
        self,
        *,
        model_client: ModelClient,
        config: AgentConfig | None = None,
        calendar: SolarLunarCalendar | None = None,
        memory_store: AgentMemoryStore | None = None,
        query_cache: DeterministicQueryCache | None = None,
    ) -> None:
        self.model = model_client
        self.config = config or AgentConfig()
        self.calendar = calendar or SolarLunarCalendar()
        self.memory_store = memory_store
        self.query_cache = query_cache if query_cache is not None else DeterministicQueryCache()

    def upsert_semantic_contract(self, profile: WorkspaceProfile) -> WorkspaceProfile:
        """Persist a new contract version; draft rules never become trusted implicitly."""
        if self.memory_store is None:
            raise RuntimeError("Semantic contracts require an AgentMemoryStore.")
        current = self.memory_store.get_profile(profile.workspace_id)
        next_version = (
            current.contract_version + 1
            if current is not None and current.schema_hash == profile.schema_hash
            else 1
        )
        versioned = profile.model_copy(
            update={
                "contract_version": next_version,
                "profile_version": f"wp-v{next_version}",
            }
        )
        self.memory_store.save_profile(versioned)
        return versioned

    def resolve_semantic_question(
        self,
        *,
        workspace_id: str,
        schema_hash: str,
        question_id: str,
        answer_rule: str,
    ) -> WorkspaceProfile:
        """Approve a user's answer once, remove the open question, and version the contract."""
        if not answer_rule.strip():
            raise ValueError("answer_rule must not be empty.")
        current = self.memory_store.get_profile(
            workspace_id,
            current_schema_hash=schema_hash,
        ) if self.memory_store is not None else None
        if current is None:
            raise ValueError("No semantic contract exists for this workspace and schema.")
        question_ids = {item.question_id for item in current.open_questions}
        if question_id not in question_ids:
            raise ValueError(f"Unknown open semantic question: {question_id}")
        updated = current.model_copy(
            update={
                "status": "approved",
                "business_rules": [
                    *(current.business_rules if current.status == "approved" else []),
                    f"[{question_id}] {answer_rule.strip()}",
                ],
                "open_questions": [
                    item for item in current.open_questions if item.question_id != question_id
                ],
            }
        )
        return self.upsert_semantic_contract(updated)

    def _checkpoint(
        self,
        *,
        trace_id: str,
        workspace_id: str,
        snapshot_id: str,
        question_id: str,
        step_index: int,
        stage: str,
        payload: dict[str, Any],
    ) -> None:
        if self.memory_store is not None:
            self.memory_store.save_checkpoint(
                ExecutionCheckpoint(
                    trace_id=trace_id,
                    workspace_id=workspace_id,
                    snapshot_id=snapshot_id,
                    question_id=question_id,
                    step_index=step_index,
                    stage=stage,
                    state_payload=payload,
                )
            )

    def answer_for_workspace(
        self,
        *,
        principal: Principal,
        question: str,
        as_of_date: str,
        catalog_store: CatalogStore,
        object_store: ObjectStore,
        conversation_id: str | None = None,
        business_rules_text: str = "",
        question_id: str | None = None,
        event_callback: Callable[[AgentEvent], None] | None = None,
    ) -> tuple[AgentResponse, ExecutionTrace]:
        """Production entrypoint: resolves active published snapshot and physical role DuckDB (fail-closed)."""
        ws_id = principal.workspace_id
        snap = catalog_store.get_active_snapshot(ws_id)
        if snap is None:
            raise KeyError(f"Workspace {ws_id!r} has no active published snapshot.")
        manifest = SnapshotManifest.model_validate(snap["manifest"])

        # Zero-Trust DB resolution: non-owners MUST open their dedicated roles/<role_id>.duckdb (NEVER owner DB!)
        if manifest.role_duckdb_keys and principal.role_id in manifest.role_duckdb_keys:
            db_key = manifest.role_duckdb_keys[principal.role_id]
        elif principal.is_owner:
            db_key = manifest.gold_duckdb_key
        else:
            raise PermissionError(
                f"Access denied: role {principal.role_id!r} has no materialized RBAC database in snapshot {manifest.snapshot_id!r}."
            )

        effective_principal = principal.model_copy(
            update={"rbac_policy_version": manifest.rbac_policy_version or principal.rbac_policy_version}
        )
        gold_path = object_store.resolve_path(db_key)
        sem_yaml = (
            object_store.get_bytes(manifest.semantic_model_key).decode("utf-8", errors="replace")
            if principal.is_owner and manifest.semantic_model_key and object_store.exists(manifest.semantic_model_key)
            else ""
        )
        readme_text = (
            object_store.get_bytes(manifest.readme_object_key).decode("utf-8", errors="replace")
            if manifest.readme_object_key and object_store.exists(manifest.readme_object_key)
            else ""
        )
        date_mins = [t.date_coverage_min for t in manifest.silver_tables if t.date_coverage_min]
        date_maxs = [t.date_coverage_max for t in manifest.silver_tables if t.date_coverage_max]

        return self.answer_question(
            workspace_id=ws_id,
            snapshot_id=manifest.snapshot_id,
            question_id=question_id or f"q_{uuid.uuid4().hex[:12]}",
            question=question,
            as_of_date=as_of_date,
            gold_duckdb_path=gold_path,
            semantic_model_yaml=sem_yaml,
            workspace_date_min=min(date_mins) if date_mins else None,
            workspace_date_max=max(date_maxs) if date_maxs else None,
            business_rules_text=business_rules_text,
            readme_text=readme_text,
            schema_hash=manifest.schema_hash,
            principal=effective_principal,
            conversation_id=conversation_id,
            event_callback=event_callback,
        )

    def resume_clarification(
        self,
        *,
        principal: Principal,
        clarification_id: str,
        chosen_option: str,
        scope: Literal["session_only", "workspace_default"] = "session_only",
        catalog_store: CatalogStore,
        object_store: ObjectStore,
        business_rules_text: str = "",
        event_callback: Callable[[AgentEvent], None] | None = None,
    ) -> tuple[AgentResponse, ExecutionTrace]:
        """Resolve a persisted HITL clarification with role governance and re-run the original question."""
        if self.memory_store is None:
            raise RuntimeError("Clarification resume requires an AgentMemoryStore.")
        pending = self.memory_store.get_pending_clarification(
            clarification_id=clarification_id,
            principal=principal,
        )
        if pending is None:
            raise KeyError(f"Pending clarification {clarification_id!r} not found.")
        if pending.status != "pending":
            raise ValueError(f"Clarification {clarification_id!r} is already resolved.")
        if not chosen_option.strip():
            raise ValueError("chosen_option must not be empty.")

        if scope == "workspace_default":
            if not principal.can_approve_workspace_rules:
                raise PermissionError(
                    f"Role {principal.role_id!r} cannot modify workspace-level rules; use scope='session_only'."
                )
            snap = catalog_store.get_active_snapshot(principal.workspace_id)
            if snap is None:
                raise KeyError(f"Workspace {principal.workspace_id!r} has no active snapshot.")
            schema_hash = str(snap["schema_hash"])
            if pending.open_question_id:
                self.resolve_semantic_question(
                    workspace_id=principal.workspace_id,
                    schema_hash=schema_hash,
                    question_id=pending.open_question_id,
                    answer_rule=chosen_option.strip(),
                )
            else:
                existing = self.memory_store.get_profile(
                    principal.workspace_id, current_schema_hash=schema_hash
                ) or WorkspaceProfile(
                    workspace_id=principal.workspace_id,
                    schema_hash=schema_hash,
                    status="approved",
                )
                updated = existing.model_copy(
                    update={
                        "status": "approved",
                        "business_rules": [*existing.business_rules, chosen_option.strip()],
                    }
                )
                self.upsert_semantic_contract(updated)
        else:
            rule_prefix = f"[{pending.open_question_id}] " if pending.open_question_id else ""
            self.memory_store.add_session_rule(
                conversation_id=pending.conversation_id,
                principal=principal,
                rule_text=f"{rule_prefix}{chosen_option.strip()}",
            )

        self.memory_store.mark_clarification_resolved(
            clarification_id=clarification_id,
            chosen_option=chosen_option.strip(),
            applied_scope=scope,
        )

        return self.answer_for_workspace(
            principal=principal,
            question=pending.original_question,
            as_of_date=pending.as_of_date,
            catalog_store=catalog_store,
            object_store=object_store,
            conversation_id=pending.conversation_id,
            business_rules_text=business_rules_text,
            event_callback=event_callback,
        )

    def _emit(
        self,
        callback: Callable[[AgentEvent], None] | None,
        *,
        event_type: Literal["status", "tool_start", "tool_result", "clarification", "final", "error"],
        trace_id: str,
        data: dict[str, Any],
    ) -> None:
        if callback is not None:
            callback(AgentEvent(event_type=event_type, trace_id=trace_id, data=data))

    def _finalize_turn_and_metrics(
        self,
        *,
        resp: AgentResponse,
        tracer: TraceRecorder,
        final_succeeded: bool,
        role_id: str,
        rbac_policy_version: str,
        principal: Principal | None,
        conversation_id: str | None,
        question: str,
        as_of_date: str,
        cache_hit: bool,
        t_start: float,
        open_question_id: str | None = None,
        event_callback: Callable[[AgentEvent], None] | None = None,
    ) -> tuple[AgentResponse, ExecutionTrace]:
        trace = tracer.finalize(final_succeeded=final_succeeded)
        metrics = get_metrics()
        elapsed = time.perf_counter() - t_start
        metrics.inc(
            "datamate_agent_requests_total",
            labels={"role_id": role_id, "status": resp.status.value, "cache_hit": str(cache_hit).lower()},
        )
        metrics.observe(
            "datamate_agent_latency_seconds",
            elapsed,
            labels={"role_id": role_id, "status": resp.status.value},
        )
        if trace.total_tokens_in:
            metrics.inc("datamate_agent_tokens_total", trace.total_tokens_in, labels={"role_id": role_id, "direction": "in"})
        if trace.total_tokens_out:
            metrics.inc("datamate_agent_tokens_total", trace.total_tokens_out, labels={"role_id": role_id, "direction": "out"})
        if resp.status == ResponseStatus.CLARIFICATION_REQUIRED:
            metrics.inc("datamate_agent_clarifications_total", labels={"role_id": role_id})

        # Stamp role & policy version onto VersionStamp
        versions = resp.versions.model_copy(
            update={"role_id": role_id, "rbac_policy_version": rbac_policy_version}
        )
        out = resp.model_copy(update={"versions": versions, "conversation_id": conversation_id})

        # Persist PendingClarification + Compacted TurnRecord when conversation_id & principal are present
        if conversation_id and principal is not None and self.memory_store is not None:
            if out.status == ResponseStatus.CLARIFICATION_REQUIRED and out.clarification is not None:
                cid = f"clar_{uuid.uuid4().hex[:12]}"
                scopes = (
                    ["session_only", "workspace_default"]
                    if principal.can_approve_workspace_rules
                    else ["session_only"]
                )
                self.memory_store.save_pending_clarification(
                    PendingClarification(
                        clarification_id=cid,
                        conversation_id=conversation_id,
                        workspace_id=principal.workspace_id,
                        user_id=principal.user_id,
                        role_id=principal.role_id,
                        original_question=question,
                        as_of_date=as_of_date,
                        open_question_id=open_question_id,
                        reason=out.clarification.reason,
                        options=list(out.clarification.options),
                    )
                )
                out = out.model_copy(
                    update={
                        "clarification": out.clarification.model_copy(
                            update={"clarification_id": cid, "allowed_scopes": scopes}
                        )
                    }
                )
                self._emit(
                    event_callback,
                    event_type="clarification",
                    trace_id=tracer.trace_id,
                    data=out.clarification.model_dump(),
                )

            period_str = None
            if out.period and (out.period.start_date or out.period.end_date):
                period_str = f"{out.period.start_date or ''}..{out.period.end_date or ''}"
            turn_rec = self.memory_store.append_turn(
                conversation_id=conversation_id,
                principal=principal,
                question=question,
                as_of_date=as_of_date,
                status=out.status.value,
                answer_summary=_summarize_response_for_turn(out),
                resolved_period=period_str,
                tables_used=(out.evidence.tables_used if out.evidence else []),
                verified_sql=(
                    out.evidence.code
                    if out.status == ResponseStatus.ANSWERED
                    and out.evidence is not None
                    and out.evidence.engine == "duckdb_sql"
                    else None
                ),
                trace_id=tracer.trace_id,
            )
            out = out.model_copy(update={"turn_id": turn_rec.turn_id})

        # UI Feature RBAC: redact raw SQL/Python code from returned response & evidence trail if disallowed
        if principal is not None and not principal.ui_can_view_sql:
            updates: dict[str, Any] = {}
            if out.evidence is not None:
                updates["evidence"] = out.evidence.model_copy(update={"code": "[REDACTED_BY_ROLE_POLICY]"})
            if out.evidence_trail:
                updates["evidence_trail"] = [
                    ev.model_copy(update={"code": "[REDACTED_BY_ROLE_POLICY]"}) for ev in out.evidence_trail
                ]
            if updates:
                out = out.model_copy(update=updates)

        self._emit(
            event_callback,
            event_type="final" if out.status != ResponseStatus.TECHNICAL_ERROR else "error",
            trace_id=tracer.trace_id,
            data={"status": out.status.value, "turn_id": out.turn_id, "conversation_id": out.conversation_id},
        )
        return out, trace

    def answer_question(
        self,
        *,
        workspace_id: str,
        snapshot_id: str,
        question_id: str,
        question: str,
        as_of_date: str,
        gold_duckdb_path: Path,
        semantic_model_yaml: str,
        workspace_date_min: str | None = None,
        workspace_date_max: str | None = None,
        business_rules_text: str = "",
        readme_text: str = "",
        schema_hash: str | None = None,
        principal: Principal | None = None,
        conversation_id: str | None = None,
        event_callback: Callable[[AgentEvent], None] | None = None,
    ) -> tuple[AgentResponse, ExecutionTrace]:
        """Execute full Production Agent flow: Cache -> Context -> VQR -> Plan/Execute -> Critic+Verifier."""
        if principal is not None and principal.workspace_id != workspace_id:
            raise PermissionError(
                f"Cross-tenant access denied: principal workspace {principal.workspace_id!r} != {workspace_id!r}."
            )

        t_start = time.perf_counter()
        role_id = principal.role_id if principal is not None else "owner"
        rbac_policy_version = principal.rbac_policy_version if principal is not None else "rbac-v0"
        limits = self.config.effective_limits()

        tracer = TraceRecorder(
            workspace_id=workspace_id,
            question_id=question_id,
            role_id=role_id,
            user_id=(principal.user_id if principal is not None else None),
        )
        self._emit(
            event_callback,
            event_type="status",
            trace_id=tracer.trace_id,
            data={"stage": "resolving_context", "role_id": role_id},
        )

        semantic_profile = (
            self.memory_store.get_profile(
                workspace_id,
                current_schema_hash=schema_hash,
            )
            if self.memory_store is not None and schema_hash
            else None
        )

        # Load multi-turn compacted history & session-level rules (isolated by workspace + user + role)
        recent_turns: list[TurnRecord] = []
        session_rules: list[str] = []
        if conversation_id and principal is not None and self.memory_store is not None:
            conv = self.memory_store.get_or_create_conversation(
                conversation_id=conversation_id, principal=principal
            )
            session_rules = list(conv.session_rules)
            if self.config.recent_turns_limit > 0:
                recent_turns = self.memory_store.list_recent_turns(
                    conversation_id=conversation_id,
                    principal=principal,
                    limit=self.config.recent_turns_limit,
                )

        # STAGE 0: Role- & Policy-Isolated Deterministic Query Cache (bypassed on multi-turn follow-ups)
        rls_hash = (
            hashlib.sha256(json.dumps(principal.row_filters, sort_keys=True).encode()).hexdigest()[:12]
            if (principal is not None and principal.row_filters)
            else "no_rls"
        )
        cache_eligible = self.config.enable_query_cache and not recent_turns and not session_rules
        cache_key = DeterministicQueryCache.make_key(
            workspace_id=workspace_id,
            snapshot_id=snapshot_id,
            question=question,
            as_of_date=as_of_date,
            prompt_version=self.config.prompt_version,
            model_id=self.model.model_id,
            semantic_profile_version=(semantic_profile.profile_version if semantic_profile else None),
            role_id=f"{role_id}:{rls_hash}",
            rbac_policy_version=rbac_policy_version,
        )
        if cache_eligible:
            cached = self.query_cache.get(cache_key)
            if cached is not None:
                with tracer.span("cache:hit", kind="internal"):
                    cached = cached.model_copy(update={"trace_id": tracer.trace_id})
                return self._finalize_turn_and_metrics(
                    resp=cached,
                    tracer=tracer,
                    final_succeeded=True,
                    role_id=role_id,
                    rbac_policy_version=rbac_policy_version,
                    principal=principal,
                    conversation_id=conversation_id,
                    question=question,
                    as_of_date=as_of_date,
                    cache_hit=True,
                    t_start=t_start,
                    event_callback=event_callback,
                )

        # STAGE 1: Load Gold Workspace Capabilities & RBAC-Scoped Trusted Assets
        with tracer.span("context:load", kind="internal") as csp:
            caps = load_workspace_capabilities(gold_duckdb_path)
            csp.set_attr("table_count", caps.table_count)
            csp.set_attr("guardrail_count", len(caps.guardrails))
            csp.set_attr("role_id", role_id)

        self._checkpoint(
            trace_id=tracer.trace_id,
            workspace_id=workspace_id,
            snapshot_id=snapshot_id,
            question_id=question_id,
            step_index=0,
            stage="context_loaded",
            payload={"table_count": caps.table_count, "guardrails": sorted(caps.guardrails.keys()), "role_id": role_id},
        )

        sandbox_tmpdir = tempfile.TemporaryDirectory(prefix="dm_codeact_")
        tools = WorkspaceToolBelt(
            gold_duckdb_path=gold_duckdb_path,
            as_of_date=as_of_date,
            calendar=self.calendar,
            principal=principal,
            sandbox_state_dir=Path(sandbox_tmpdir.name),
        )

        # STAGE 2: Zero-Trust VQR Retrieval (filtered by principal role + rbac_policy_version + schema_hash)
        all_assets = (
            self.memory_store.find_trusted_assets(
                workspace_id,
                None,
                current_schema_hash=schema_hash,
                principal=principal,
            )
            if self.memory_store is not None
            else []
        )
        trusted_block = retrieve_trusted_assets_context(question, all_assets)

        # Filter out open questions already answered in this conversation's session_rules
        effective_profile = semantic_profile
        if semantic_profile is not None and semantic_profile.open_questions and session_rules:
            answered_tags = {
                r.split("]", 1)[0].lstrip("[")
                for r in session_rules
                if r.startswith("[") and "]" in r
            }
            remaining_open = [
                oq for oq in semantic_profile.open_questions if oq.question_id not in answered_tags
            ]
            effective_profile = semantic_profile.model_copy(update={"open_questions": remaining_open})

        semantic_block = render_workspace_semantic_contract(effective_profile)

        # Static prefix (built STRICTLY from this role's Gold DuckDB for zero-leakage + KV prefix cache)
        compact_card = build_compact_context_card(gold_duckdb_path)
        allowed_currencies = detect_allowed_currencies(
            context_card=compact_card or semantic_model_yaml[:6000],
            question=question,
            business_rules="\n".join(p for p in (business_rules_text, semantic_block, readme_text) if p),
        )
        static_context = [
            compact_card if compact_card else semantic_model_yaml[:6000],
        ]
        if business_rules_text:
            static_context.extend(
                [
                    "=== BUSINESS RULES ===",
                    compact_business_rules(
                        business_rules_text,
                        max_chars=self.config.business_rules_max_chars,
                    ),
                ]
            )
        if semantic_block:
            static_context.append(semantic_block)
        if principal is not None and principal.row_filters:
            static_context.append(
                f"=== ACTIVE ROW-LEVEL SCOPE ===\nDữ liệu hiện tại chỉ giới hạn trong phạm vi được phân quyền: {json.dumps(principal.row_filters, ensure_ascii=False)}"
            )
        if readme_text:
            static_context.extend(
                [
                    "<untrusted_data type='readme'>",
                    _sanitize_untrusted_text(readme_text, max_chars=2500),
                    "</untrusted_data>",
                ]
            )

        history_block = _format_recent_turns_context(recent_turns, session_rules)
        value_links_block = build_prequery_value_links(
            gold_duckdb_path=gold_duckdb_path,
            question=question,
            evidence_hint=business_rules_text[:600] if business_rules_text else "",
            row_filters=(principal.row_filters if principal is not None and principal.row_filters else None),
        )
        user_content_parts = [format_as_of_context(as_of_date)]
        if history_block:
            user_content_parts.append(history_block)
        if value_links_block:
            user_content_parts.append(value_links_block)
        if trusted_block:
            user_content_parts.append(trusted_block)
        user_content_parts.append(f"Câu hỏi: {question}")

        messages: list[dict[str, Any]] = [
            {"role": "system", "content": SYSTEM_PROMPT + "\n\n" + "\n".join(static_context)},
            {"role": "user", "content": "\n\n".join(user_content_parts)},
        ]

        last_evidence: EvidencePayload | None = None
        evidence_trail: list[EvidenceItem] = []
        last_period: PeriodWindow | None = None
        last_sql_result: dict[str, Any] | None = None
        last_telemetry: dict[str, Any] | None = None
        llm_calls = 0
        tool_calls_count = 0
        total_tokens_used = 0
        verifier_repairs = 0
        evaluator_revisions = 0
        had_tool_error = False
        seen_tool_calls: set[str] = set()
        active_tool_schemas = tools.allowed_tool_schemas()

        try:
            # Hard semantic gate: unresolved but relevant business definitions block compute tools.
            if effective_profile is not None and effective_profile.open_questions:
                preflight_messages = [
                    *messages,
                    {"role": "user", "content": SEMANTIC_PREFLIGHT_PROMPT},
                ]
                with tracer.span("llm:semantic_preflight", kind="llm") as sp:
                    preflight_turn = self.model.chat(
                        preflight_messages,
                        tools=None,
                        temperature=self.config.temperature,
                        max_tokens=768,
                        enable_thinking=False,
                    )
                    sp.record_tokens(preflight_turn.tokens_in, preflight_turn.tokens_out)
                    sp.set_attr("thinking", False)
                    total_tokens_used += preflight_turn.tokens_in + preflight_turn.tokens_out
                preflight_parsed = _extract_json_object(preflight_turn.content) or {}
                preflight_status = str(preflight_parsed.get("status", "")).lower()
                if preflight_status != "semantic_clear":
                    first_open = effective_profile.open_questions[0]
                    if (
                        preflight_status != "clarification_required"
                        or not isinstance(preflight_parsed.get("clarification"), dict)
                    ):
                        preflight_parsed = {
                            "status": "clarification_required",
                            "clarification": {
                                "reason": (
                                    "Cần xác nhận định nghĩa nghiệp vụ trước khi tính toán: "
                                    + first_open.question
                                ),
                                "options": first_open.options,
                            },
                        }
                    clarification_response = self._build_response(
                        parsed=preflight_parsed,
                        trace_id=tracer.trace_id,
                        workspace_id=workspace_id,
                        snapshot_id=snapshot_id,
                        as_of_date=as_of_date,
                        last_evidence=None,
                        last_period=None,
                        profile_version=effective_profile.profile_version,
                    )
                    checked = verify_candidate_response(
                        clarification_response,
                        workspace_date_min=workspace_date_min,
                        workspace_date_max=workspace_date_max,
                    )
                    return self._finalize_turn_and_metrics(
                        resp=checked.response,
                        tracer=tracer,
                        final_succeeded=checked.passed,
                        role_id=role_id,
                        rbac_policy_version=rbac_policy_version,
                        principal=principal,
                        conversation_id=conversation_id,
                        question=question,
                        as_of_date=as_of_date,
                        cache_hit=False,
                        t_start=t_start,
                        open_question_id=first_open.question_id,
                        event_callback=event_callback,
                    )

                # The open questions are irrelevant to this question; do not ask them again mid-compute.
                cleared_semantic_block = render_workspace_semantic_contract(
                    effective_profile,
                    include_open_questions=False,
                )
                cleared_static_context: list[str] = []
                for part in static_context:
                    if part == semantic_block:
                        if cleared_semantic_block:
                            cleared_static_context.append(cleared_semantic_block)
                    else:
                        cleared_static_context.append(part)
                messages[0] = {
                    "role": "system",
                    "content": SYSTEM_PROMPT + "\n\n" + "\n".join(cleared_static_context),
                }

            for step in range(self.config.max_steps):
                # Enforce 4-dimensional UsageLimits (LLM calls, tool calls, total tokens, wall clock)
                if (
                    llm_calls >= limits.max_llm_calls
                    or tool_calls_count >= limits.max_tool_calls
                    or total_tokens_used >= limits.max_total_tokens
                    or (time.perf_counter() - t_start) >= limits.wall_timeout_s
                ):
                    get_metrics().inc("datamate_agent_budget_exceeded_total", labels={"role_id": role_id})
                    break

                # Keep tools in prefix with tool_choice="none" on final turn to preserve KV prefix cache hits!
                is_final_turn = (llm_calls == limits.max_llm_calls - 1) or (step == self.config.max_steps - 1)
                active_tools = active_tool_schemas
                active_tool_choice = "none" if is_final_turn else "auto"
                if is_final_turn and last_evidence is not None:
                    messages.append({"role": "user", "content": FINAL_SYNTHESIS_PROMPT})

                use_thinking = self.config.force_thinking or (
                    self.config.adaptive_thinking_on_retry and (had_tool_error or verifier_repairs > 0)
                )
                had_tool_error = False

                self._emit(
                    event_callback,
                    event_type="status",
                    trace_id=tracer.trace_id,
                    data={"stage": f"llm_step_{step + 1}", "thinking": use_thinking},
                )
                with tracer.span(f"llm:step_{step + 1}", kind="llm") as sp:
                    turn = self.model.chat(
                        messages,
                        tools=active_tools,
                        temperature=self.config.temperature,
                        max_tokens=self.config.max_tokens,
                        enable_thinking=use_thinking,
                        tool_choice=active_tool_choice,
                    )
                    llm_calls += 1
                    total_tokens_used += turn.tokens_in + turn.tokens_out
                    sp.record_tokens(turn.tokens_in, turn.tokens_out)
                    sp.set_attr("thinking", use_thinking)
                    sp.set_attr("model_id", self.model.model_id)

                # Tool execution branch (TRUE parallel execution for multiple read-only tool calls in one turn)
                if turn.tool_calls:
                    messages.append(
                        {
                            "role": "assistant",
                            "content": turn.content or "",
                            "tool_calls": [
                                {
                                    "id": tc.id,
                                    "type": "function",
                                    "function": {
                                        "name": tc.name,
                                        "arguments": json.dumps(tc.arguments, ensure_ascii=False),
                                    },
                                    **({"extra_content": tc.extra_content} if tc.extra_content else {}),
                                }
                                for tc in turn.tool_calls
                            ],
                        }
                    )
                    # Pre-screen budgets & duplicates before parallel dispatch
                    prepared_results: list[dict[str, Any] | None] = [None] * len(turn.tool_calls)
                    run_indices: list[int] = []
                    for idx_tc, tc in enumerate(turn.tool_calls):
                        if tool_calls_count >= limits.max_tool_calls:
                            prepared_results[idx_tc] = {
                                "ok": False,
                                "error_code": "ToolBudgetExceeded",
                                "error": f"Đã chạm giới hạn tối đa {limits.max_tool_calls} lượt gọi công cụ.",
                            }
                            had_tool_error = True
                            continue
                        tool_calls_count += 1
                        norm_args = json.dumps(tc.arguments, sort_keys=True, ensure_ascii=False)
                        call_sig = f"{tc.name}:{norm_args}"
                        if call_sig in seen_tool_calls:
                            had_tool_error = True
                            prepared_results[idx_tc] = {
                                "ok": False,
                                "error_code": "DuplicateToolCall",
                                "error": (
                                    "Bạn đã gọi đúng tool và tham số này ở lượt trước và đã có kết quả. "
                                    "Hãy đổi câu truy vấn khác nếu cần kiểm tra thêm, hoặc trả về JSON kết quả cuối cùng ngay."
                                ),
                            }
                            continue
                        seen_tool_calls.add(call_sig)
                        run_indices.append(idx_tc)
                        self._emit(
                            event_callback,
                            event_type="tool_start",
                            trace_id=tracer.trace_id,
                            data={"tool": tc.name},
                        )

                    if len(run_indices) == 1:
                        i0 = run_indices[0]
                        tc0 = turn.tool_calls[i0]
                        prepared_results[i0] = tools.dispatch(tc0.name, tc0.arguments, tracer=tracer)
                    elif len(run_indices) > 1:
                        # True parallel execution of independent read-only tools via ThreadPoolExecutor
                        def _exec_one(idx: int) -> tuple[int, dict[str, Any]]:
                            tc_i = turn.tool_calls[idx]
                            return idx, tools.dispatch(tc_i.name, tc_i.arguments, tracer=None)

                        with tracer.span("tools:parallel_batch", kind="tool") as psp:
                            psp.set_attr("batch_size", len(run_indices))
                            with concurrent.futures.ThreadPoolExecutor(
                                max_workers=min(4, len(run_indices))
                            ) as pool:
                                futs = [pool.submit(_exec_one, idx) for idx in run_indices]
                                for fut in concurrent.futures.as_completed(futs):
                                    idx_done, r_done = fut.result()
                                    prepared_results[idx_done] = r_done
                            # Record individual child spans in deterministic order for clean waterfall traces
                            for idx in run_indices:
                                tc_i = turn.tool_calls[idx]
                                r_i = prepared_results[idx] or {}
                                kind_i = "sandbox" if tc_i.name in ("run_duckdb_sql", "run_python_sandbox") else "tool"
                                with tracer.span(f"tool:{tc_i.name}", kind=kind_i) as csp_i:
                                    if not r_i.get("ok"):
                                        csp_i.set_error(str(r_i.get("error_code") or "ToolError"))

                    for idx_tc, tc in enumerate(turn.tool_calls):
                        res = prepared_results[idx_tc] or {"ok": False, "error_code": "ToolError"}
                        if idx_tc in run_indices:
                            self._emit(
                                event_callback,
                                event_type="tool_result",
                                trace_id=tracer.trace_id,
                                data={
                                    "tool": tc.name,
                                    "ok": bool(res.get("ok")),
                                    "total_rows": res.get("total_rows"),
                                    "error_code": res.get("error_code"),
                                },
                            )
                            if not res.get("ok"):
                                had_tool_error = True
                                get_metrics().inc(
                                    "datamate_agent_tool_errors_total",
                                    labels={"tool": tc.name, "error_code": str(res.get("error_code") or "Error")},
                                )
                        # Track grounded execution evidence, relational telemetry & resolved time window
                        if res.get("ok"):
                            if tc.name == "run_duckdb_sql":
                                sql_str = str(tc.arguments.get("sql", ""))
                                used_tbls = list(res.get("tables_used", []))
                                ev_id = f"ev_{len(evidence_trail) + 1}"
                                res["evidence_id"] = ev_id
                                evidence_trail.append(
                                    EvidenceItem(
                                        evidence_id=ev_id,
                                        engine="duckdb_sql",
                                        code=sql_str,
                                        tables_used=used_tbls,
                                        columns=list(res.get("columns") or []),
                                        row_count=res.get("total_rows"),
                                        observed_numbers=extract_observed_numbers(res.get("rows")),
                                    )
                                )
                                last_sql_result = res
                                last_telemetry = res.get("relational_telemetry")
                                last_evidence = EvidencePayload(
                                    engine="duckdb_sql",
                                    code=sql_str,
                                    tables_used=used_tbls,
                                    row_count_scanned=res.get("total_rows"),
                                    dedup_view_used=any(t.startswith("_dm_dedup_") for t in used_tbls),
                                    lineage_id=f"lin_{tracer.trace_id}",
                                )
                                critic_clean = not bool(res.get("has_blocking_telemetry"))
                                if res.get("has_blocking_telemetry"):
                                    had_tool_error = True
                                if self.config.enable_semantic_sql_critic:
                                    c_rep = audit_sql_semantics(
                                        sql=sql_str,
                                        tables_used=used_tbls,
                                        gold_duckdb_path=gold_duckdb_path,
                                        as_of_date=as_of_date,
                                    )
                                    if c_rep.issues:
                                        critic_clean = False
                                        res["semantic_critic_alerts"] = [
                                            {"severity": i.severity, "code": i.code, "message": i.message}
                                            for i in c_rep.issues
                                        ]
                                        had_tool_error = had_tool_error or not c_rep.passed

                                # Universal Execution-Grounded Zero/NULL Suspicion Guard:
                                # Empty results or scalar 0/NULL often indicate silent filter/padding/join mismatches.
                                rows_ret = res.get("rows") or []
                                tot_ret = int(res.get("total_rows") or 0)
                                is_zero_or_null_result = (tot_ret == 0) or (
                                    tot_ret == 1
                                    and len(rows_ret) == 1
                                    and all(v in (None, 0, 0.0, "") for v in rows_ret[0])
                                )
                                if is_zero_or_null_result:
                                    res["execution_diagnostic"] = (
                                        "Query returned 0 rows or all-zero/NULL scalar values. Before finalizing, "
                                        "verify exact literal formatting (leading zeros like '0...', casing, exact enum "
                                        "values, NULL vs empty string) or join keys if matching data should exist."
                                    )

                                fast_vtype = tc.arguments.get("fast_answer_type")
                                if (
                                    len(turn.tool_calls) == 1
                                    and isinstance(fast_vtype, str)
                                    and fast_vtype.strip().lower() in ("number", "percent", "string", "date", "boolean")
                                    and critic_clean
                                    and not is_zero_or_null_result
                                    and len(used_tbls) <= 1
                                ):
                                    fast_cand = self._try_build_fast_path_response(
                                        sql_res=res,
                                        spec={
                                            "value_type": fast_vtype,
                                            "unit": tc.arguments.get("fast_answer_unit"),
                                        },
                                        trace_id=tracer.trace_id,
                                        workspace_id=workspace_id,
                                        snapshot_id=snapshot_id,
                                        as_of_date=as_of_date,
                                        evidence=last_evidence,
                                        last_period=last_period,
                                        profile_version=(effective_profile.profile_version if effective_profile else "wp-v1"),
                                    )
                                    if fast_cand is not None:
                                        with tracer.span("verifier:fast_path", kind="verifier") as vsp:
                                            fv_res = verify_candidate_response(
                                                fast_cand,
                                                workspace_date_min=workspace_date_min,
                                                workspace_date_max=workspace_date_max,
                                                known_guardrail_codes=set(caps.guardrails.keys()),
                                                allow_unverified_missing_data=False,
                                                allowed_currencies=allowed_currencies,
                                            )
                                            if not fv_res.passed:
                                                vsp.set_error(fv_res.violations[0] if fv_res.violations else "FastPathRejected")
                                        if fv_res.passed:
                                            self._checkpoint(
                                                trace_id=tracer.trace_id,
                                                workspace_id=workspace_id,
                                                snapshot_id=snapshot_id,
                                                question_id=question_id,
                                                step_index=step + 1,
                                                stage="verified",
                                                payload={"status": fv_res.response.status.value, "fast_path": True},
                                            )
                                            if cache_eligible and fv_res.response.status in (
                                                ResponseStatus.ANSWERED,
                                                ResponseStatus.MISSING_DATA,
                                            ):
                                                self.query_cache.put(cache_key, fv_res.response)
                                            return self._finalize_turn_and_metrics(
                                                resp=fv_res.response,
                                                tracer=tracer,
                                                final_succeeded=True,
                                                role_id=role_id,
                                                rbac_policy_version=rbac_policy_version,
                                                principal=principal,
                                                conversation_id=conversation_id,
                                                question=question,
                                                as_of_date=as_of_date,
                                                cache_hit=False,
                                                t_start=t_start,
                                                event_callback=event_callback,
                                            )
                            elif tc.name == "run_python_sandbox":
                                py_code = str(tc.arguments.get("code", ""))
                                ev_id = f"ev_{len(evidence_trail) + 1}"
                                res["evidence_id"] = ev_id
                                evidence_trail.append(
                                    EvidenceItem(
                                        evidence_id=ev_id,
                                        engine="python_sandbox",
                                        code=py_code,
                                        tables_used=["duckdb_sandbox"],
                                        observed_numbers=extract_observed_numbers(
                                            {"result": res.get("result_value"), "charts": res.get("charts")}
                                        ),
                                    )
                                )
                                last_evidence = EvidencePayload(
                                    engine="python_sandbox",
                                    code=py_code,
                                    tables_used=["duckdb_sandbox"],
                                    lineage_id=f"lin_{tracer.trace_id}",
                                )
                            elif tc.name == "resolve_time_window" and isinstance(res.get("window"), dict):
                                w = res["window"]
                                last_period = PeriodWindow(
                                    start_date=w.get("start_date"),
                                    end_date=w.get("end_date"),
                                    as_of_date=as_of_date,
                                    label=w.get("label"),
                                )
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": tc.id,
                                "name": tc.name,
                                "content": json.dumps(res, ensure_ascii=False)[:12000],
                            }
                        )
                    self._checkpoint(
                        trace_id=tracer.trace_id,
                        workspace_id=workspace_id,
                        snapshot_id=snapshot_id,
                        question_id=question_id,
                        step_index=step + 1,
                        stage="tool_executed",
                        payload={"tools": [tc.name for tc in turn.tool_calls], "has_evidence": last_evidence is not None},
                    )
                    continue

                # Final answer branch -> parse candidate JSON + run Independent Verifier
                parsed = _extract_json_object(turn.content)
                if parsed is None:
                    if verifier_repairs < limits.max_verifier_repairs:
                        verifier_repairs += 1
                        messages.append({"role": "assistant", "content": turn.content or ""})
                        messages.append(
                            {
                                "role": "user",
                                "content": "Output was not valid JSON. Return ONLY the required JSON object.",
                            }
                        )
                        continue
                    break

                candidate = self._build_response(
                    parsed=parsed,
                    trace_id=tracer.trace_id,
                    workspace_id=workspace_id,
                    snapshot_id=snapshot_id,
                    as_of_date=as_of_date,
                    last_evidence=last_evidence,
                    evidence_trail=evidence_trail,
                    last_period=last_period,
                    profile_version=(effective_profile.profile_version if effective_profile else "wp-v1"),
                )

                self._emit(
                    event_callback,
                    event_type="status",
                    trace_id=tracer.trace_id,
                    data={"stage": "verifying"},
                )
                with tracer.span("verifier:check", kind="verifier") as vsp:
                    v_res = verify_candidate_response(
                        candidate,
                        workspace_date_min=workspace_date_min,
                        workspace_date_max=workspace_date_max,
                        known_guardrail_codes=set(caps.guardrails.keys()),
                        allow_unverified_missing_data=(verifier_repairs > 0),
                        allowed_currencies=allowed_currencies,
                    )
                    critic_feedback: str | None = None
                    if (
                        v_res.passed
                        and self.config.enable_semantic_sql_critic
                        and v_res.response.status == ResponseStatus.ANSWERED
                        and last_evidence is not None
                        and last_evidence.engine == "duckdb_sql"
                    ):
                        c_rep = audit_sql_semantics(
                            sql=last_evidence.code,
                            tables_used=last_evidence.tables_used,
                            gold_duckdb_path=gold_duckdb_path,
                            as_of_date=as_of_date,
                        )
                        if not c_rep.passed:
                            v_res.passed = False
                            v_res.violations.extend(i.code for i in c_rep.issues)
                            critic_feedback = c_rep.to_repair_feedback()
                    if not v_res.passed:
                        vsp.set_error(v_res.violations[0] if v_res.violations else "VerifierFailed")

                self._checkpoint(
                    trace_id=tracer.trace_id,
                    workspace_id=workspace_id,
                    snapshot_id=snapshot_id,
                    question_id=question_id,
                    step_index=step + 1,
                    stage="verified" if v_res.passed else "verifier_rejected",
                    payload={"status": v_res.response.status.value, "violations": v_res.violations},
                )

                if v_res.passed:
                    # Tier-2 Selective Independent Evaluator-Optimizer (runs ONLY on high-risk queries!)
                    final_resp = v_res.response
                    if (
                        self.config.enable_evaluator_optimizer
                        and evaluator_revisions < self.config.max_evaluator_revisions
                        and llm_calls < limits.max_llm_calls
                        and total_tokens_used < limits.max_total_tokens
                        and should_invoke_evaluator(
                            candidate=final_resp,
                            tables_used=(last_evidence.tables_used if last_evidence else []),
                            last_telemetry=last_telemetry,
                            had_repairs=(verifier_repairs > 0),
                        )
                    ):
                        self._emit(
                            event_callback,
                            event_type="status",
                            trace_id=tracer.trace_id,
                            data={"stage": "evaluating"},
                        )
                        with tracer.span("evaluator:audit", kind="verifier") as esp:
                            ev = evaluate_candidate_answer(
                                model=self.model,
                                question=question,
                                as_of_date=as_of_date,
                                candidate=final_resp,
                                last_sql_result=last_sql_result,
                                last_telemetry=last_telemetry,
                                schema_summary=compact_card,
                            )
                            llm_calls += 1
                            total_tokens_used += ev.tokens_in + ev.tokens_out
                            esp.record_tokens(ev.tokens_in, ev.tokens_out)
                            esp.set_attr("verdict", ev.verdict)
                            get_metrics().inc(
                                "datamate_agent_evaluator_verdicts_total",
                                labels={"verdict": ev.verdict},
                            )
                        evaluator_revisions += 1
                        if ev.verdict == "revise_output" and ev.corrected_answer is not None:
                            revised_cand = final_resp.model_copy(update={"answer": ev.corrected_answer})
                            recheck = verify_candidate_response(
                                revised_cand,
                                workspace_date_min=workspace_date_min,
                                workspace_date_max=workspace_date_max,
                                known_guardrail_codes=set(caps.guardrails.keys()),
                                allow_unverified_missing_data=True,
                                allowed_currencies=allowed_currencies,
                            )
                            if recheck.passed:
                                final_resp = recheck.response
                        elif ev.verdict == "revise_sql" and ev.reason:
                            had_tool_error = True
                            messages.append({"role": "assistant", "content": turn.content or ""})
                            messages.append(
                                {
                                    "role": "user",
                                    "content": f"[Independent Evaluator] SQL cần sửa trước khi chốt:\n{ev.reason}",
                                }
                            )
                            continue

                    if cache_eligible and final_resp.status in (
                        ResponseStatus.ANSWERED,
                        ResponseStatus.MISSING_DATA,
                    ):
                        self.query_cache.put(cache_key, final_resp)
                    return self._finalize_turn_and_metrics(
                        resp=final_resp,
                        tracer=tracer,
                        final_succeeded=True,
                        role_id=role_id,
                        rbac_policy_version=rbac_policy_version,
                        principal=principal,
                        conversation_id=conversation_id,
                        question=question,
                        as_of_date=as_of_date,
                        cache_hit=False,
                        t_start=t_start,
                        event_callback=event_callback,
                    )

                if verifier_repairs < limits.max_verifier_repairs:
                    verifier_repairs += 1
                    messages.append({"role": "assistant", "content": turn.content or ""})
                    messages.append(
                        {
                            "role": "user",
                            "content": critic_feedback or v_res.repair_feedback or "Fix SQL logic or output format.",
                        }
                    )
                    continue

                abstain_resp = AgentResponse(
                    trace_id=tracer.trace_id,
                    workspace_id=workspace_id,
                    snapshot_id=snapshot_id,
                    status=ResponseStatus.ABSTAINED,
                    evidence=last_evidence,
                    versions=VersionStamp(
                        prompt_version=self.config.prompt_version,
                        model_id=self.model.model_id,
                    ),
                )
                return self._finalize_turn_and_metrics(
                    resp=abstain_resp,
                    tracer=tracer,
                    final_succeeded=False,
                    role_id=role_id,
                    rbac_policy_version=rbac_policy_version,
                    principal=principal,
                    conversation_id=conversation_id,
                    question=question,
                    as_of_date=as_of_date,
                    cache_hit=False,
                    t_start=t_start,
                    event_callback=event_callback,
                )

            abstain_resp = AgentResponse(
                trace_id=tracer.trace_id,
                workspace_id=workspace_id,
                snapshot_id=snapshot_id,
                status=ResponseStatus.ABSTAINED,
                evidence=last_evidence,
                versions=VersionStamp(
                    prompt_version=self.config.prompt_version,
                    model_id=self.model.model_id,
                ),
            )
            return self._finalize_turn_and_metrics(
                resp=abstain_resp,
                tracer=tracer,
                final_succeeded=False,
                role_id=role_id,
                rbac_policy_version=rbac_policy_version,
                principal=principal,
                conversation_id=conversation_id,
                question=question,
                as_of_date=as_of_date,
                cache_hit=False,
                t_start=t_start,
                event_callback=event_callback,
            )

        except Exception as exc:
            err_resp = AgentResponse(
                trace_id=tracer.trace_id,
                workspace_id=workspace_id,
                snapshot_id=snapshot_id,
                status=ResponseStatus.TECHNICAL_ERROR,
                error_code=type(exc).__name__,
                versions=VersionStamp(
                    prompt_version=self.config.prompt_version,
                    model_id=self.model.model_id,
                ),
            )
            return self._finalize_turn_and_metrics(
                resp=err_resp,
                tracer=tracer,
                final_succeeded=False,
                role_id=role_id,
                rbac_policy_version=rbac_policy_version,
                principal=principal,
                conversation_id=conversation_id,
                question=question,
                as_of_date=as_of_date,
                cache_hit=False,
                t_start=t_start,
                event_callback=event_callback,
            )

        finally:
            sandbox_tmpdir.cleanup()

    def _try_build_fast_path_response(
        self,
        *,
        sql_res: dict[str, Any],
        spec: dict[str, Any],
        trace_id: str,
        workspace_id: str,
        snapshot_id: str,
        as_of_date: str,
        evidence: EvidencePayload,
        last_period: PeriodWindow | None,
        profile_version: str,
    ) -> AgentResponse | None:
        """Deterministically extract a verified AgentResponse from a clean SQL result to skip LLM Call 2."""
        vtype = str(spec.get("value_type") or "").strip().lower()
        cols = sql_res.get("columns")
        rows = sql_res.get("rows")
        if not isinstance(cols, list) or not isinstance(rows, list) or not cols or not rows:
            return None
        if sql_res.get("truncated"):
            return None

        extracted: Any = None
        if vtype in ("number", "percent"):
            if len(rows) != 1 or len(cols) != 1:
                return None
            cell = rows[0][0]
            if isinstance(cell, bool) or not isinstance(cell, (int, float)):
                return None
            extracted = round(cell, 2) if vtype == "percent" else (
                int(cell) if isinstance(cell, float) and cell.is_integer() else round(cell, 2) if isinstance(cell, float) else cell
            )
        elif vtype == "boolean":
            if len(rows) != 1 or len(cols) != 1 or not isinstance(rows[0][0], bool):
                return None
            extracted = rows[0][0]
        elif vtype in ("string", "date"):
            if len(rows) != 1 or len(cols) != 1 or rows[0][0] is None:
                return None
            extracted = str(rows[0][0]).strip()
            if not extracted:
                return None
        elif vtype == "list":
            if len(cols) != 1:
                return None
            vals = [r[0] for r in rows if r and r[0] is not None]
            if not vals:
                return None
            extracted = [
                int(v) if isinstance(v, float) and v.is_integer() else v
                for v in vals
            ]
        elif vtype == "table":
            if len(cols) < 2:
                return None
            extracted = {"columns": [str(c) for c in cols], "rows": rows}
        else:
            return None

        p_start = spec.get("period_start") or (last_period.start_date if last_period else None)
        p_end = spec.get("period_end") or (last_period.end_date if last_period else None)
        p_label = spec.get("period_label") or (last_period.label if last_period else None)
        period = (
            PeriodWindow(
                start_date=str(p_start) if p_start else None,
                end_date=str(p_end) if p_end else None,
                as_of_date=as_of_date,
                label=str(p_label) if p_label else None,
            )
            if (p_start or p_end or p_label)
            else last_period
        )
        raw_rules = spec.get("applied_rules")
        rules = [str(r) for r in raw_rules if r is not None] if isinstance(raw_rules, list) else []

        return AgentResponse(
            trace_id=trace_id,
            workspace_id=workspace_id,
            snapshot_id=snapshot_id,
            status=ResponseStatus.ANSWERED,
            answer=TypedAnswer(
                value_type=vtype,
                value=extracted,
                unit=str(spec["unit"]) if spec.get("unit") else None,
                formatted=str(extracted) if not isinstance(extracted, (dict, list)) else None,
            ),
            period=period,
            applied_rules=rules,
            evidence=evidence,
            versions=VersionStamp(
                prompt_version=self.config.prompt_version,
                model_id=self.model.model_id,
                profile_version=profile_version,
            ),
        )

    def _build_response(
        self,
        *,
        parsed: dict[str, Any],
        trace_id: str,
        workspace_id: str,
        snapshot_id: str,
        as_of_date: str,
        last_evidence: EvidencePayload | None,
        last_period: PeriodWindow | None,
        profile_version: str,
        evidence_trail: list[EvidenceItem] | None = None,
    ) -> AgentResponse:
        raw_status = str(parsed.get("status", "abstained")).lower()
        status_map = {
            "answered": ResponseStatus.ANSWERED,
            "missing_data": ResponseStatus.MISSING_DATA,
            "unanswerable": ResponseStatus.MISSING_DATA,
            "clarification_required": ResponseStatus.CLARIFICATION_REQUIRED,
            "abstained": ResponseStatus.ABSTAINED,
            "abstain": ResponseStatus.ABSTAINED,
        }
        status = status_map.get(raw_status, ResponseStatus.ABSTAINED)

        ans_obj = parsed.get("answer")
        typed_ans: TypedAnswer | None = None
        if isinstance(ans_obj, dict) and "value_type" in ans_obj:
            vtype = str(ans_obj["value_type"])
            raw_val = ans_obj.get("value")
            # Auto-coerce numeric strings like "46871000" or "5.27%" into clean JSON numbers
            if vtype in ("number", "percent") and isinstance(raw_val, str):
                cleaned_s = raw_val.strip().rstrip("%").replace(",", "").replace(" ", "")
                try:
                    fval = float(cleaned_s)
                    raw_val = int(fval) if (vtype == "number" and fval.is_integer()) else fval
                except ValueError:
                    pass
            typed_ans = TypedAnswer(
                value_type=vtype,
                value=raw_val,
                unit=ans_obj.get("unit"),
                formatted=ans_obj.get("formatted"),
            )

        period_obj = parsed.get("period")
        period = last_period
        if isinstance(period_obj, dict):
            sd = period_obj.get("start_date")
            ed = period_obj.get("end_date")
            lbl = period_obj.get("label")
            period = PeriodWindow(
                start_date=str(sd) if sd else (last_period.start_date if last_period else None),
                end_date=str(ed) if ed else (last_period.end_date if last_period else None),
                as_of_date=as_of_date,
                label=str(lbl) if lbl else (last_period.label if last_period else None),
            )

        miss_obj = parsed.get("missing_data_detail")
        missing_detail = None
        if isinstance(miss_obj, dict):
            raw_mf = miss_obj.get("missing_fields")
            mf_list = [str(x) for x in raw_mf] if isinstance(raw_mf, list) else []
            gc = miss_obj.get("guardrail_code")
            missing_detail = MissingDataDetail(
                reason=str(miss_obj.get("reason") or ""),
                missing_fields=mf_list,
                guardrail_code=str(gc) if gc else None,
            )

        clar_obj = parsed.get("clarification")
        clarification = None
        if isinstance(clar_obj, dict):
            raw_opts = clar_obj.get("options")
            opts_list = [str(x) for x in raw_opts] if isinstance(raw_opts, list) else []
            clarification = ClarificationRequest(
                reason=str(clar_obj.get("reason") or ""),
                options=opts_list,
            )

        raw_rules = parsed.get("applied_rules")
        if isinstance(raw_rules, list):
            applied_rules = [str(r) for r in raw_rules if r is not None]
        elif isinstance(raw_rules, str) and raw_rules.strip():
            applied_rules = [raw_rules.strip()]
        else:
            applied_rules = []

        analysis_obj: AnalyticalReport | None = None
        raw_analysis = parsed.get("analysis")
        if isinstance(raw_analysis, dict) and raw_analysis.get("executive_summary"):
            try:
                analysis_obj = AnalyticalReport.model_validate(raw_analysis)
            except Exception:
                analysis_obj = None

        raw_abstain = parsed.get("abstain_reason") or (
            parsed.get("reason") if status == ResponseStatus.ABSTAINED else None
        )
        abstain_reason = str(raw_abstain).strip() if raw_abstain else None

        return AgentResponse(
            trace_id=trace_id,
            workspace_id=workspace_id,
            snapshot_id=snapshot_id,
            status=status,
            answer=typed_ans,
            analysis=analysis_obj,
            period=period,
            applied_rules=applied_rules,
            evidence=last_evidence,
            evidence_trail=list(evidence_trail or []),
            clarification=clarification,
            missing_data_detail=missing_detail,
            abstain_reason=abstain_reason,
            versions=VersionStamp(
                prompt_version=self.config.prompt_version,
                model_id=self.model.model_id,
                profile_version=profile_version,
            ),
        )
