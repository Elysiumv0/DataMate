"""Agent Memory, Multi-Turn Conversations, Clarify-Resume, Feedback & RBAC-Scoped VQR."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Literal

from pydantic import BaseModel, Field

from datamate.core.contracts.security import Principal


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class WorkspaceOpenQuestion(BaseModel):
    """Unresolved semantic choice that may require user clarification before SQL execution."""

    question_id: str
    question: str
    options: list[str] = Field(default_factory=list)
    topics: list[str] = Field(default_factory=list)


class WorkspaceProfile(BaseModel):
    """Versioned Workspace Semantic Contract; only approved rules are trusted at query time."""

    workspace_id: str
    profile_version: str = "wp-v1"
    contract_version: int = 1
    schema_hash: str | None = None
    status: str = Field(default="approved", description="draft | approved")
    business_rules: list[str] = Field(default_factory=list)
    default_ranking_metric: str = Field(default="quantity_base_unit")
    exclude_cancelled_orders: bool = True
    exclude_returned_orders: bool = True
    timezone: str = "Asia/Ho_Chi_Minh"
    open_questions: list[WorkspaceOpenQuestion] = Field(default_factory=list)


class TrustedAsset(BaseModel):
    """Workspace- & RBAC-scoped Verified Query Repository entry (Snowflake VQR / Databricks Trusted Asset)."""

    asset_id: str
    workspace_id: str
    schema_hash: str
    domain: str
    question_pattern: str
    verified_sql: str
    verified_by: str = "eval_or_owner"
    needs_reverification: bool = False
    required_tags: list[str] = Field(
        default_factory=list,
        description="Sensitivity tags required to read this VQR entry; non-owners denied unless all tags allowed",
    )
    rbac_policy_version: str = Field(default="rbac-v0")


class ExecutionCheckpoint(BaseModel):
    """Per-step persisted Agent execution state for audit, replay, and crash recovery."""

    trace_id: str
    workspace_id: str
    snapshot_id: str
    question_id: str
    step_index: int
    stage: str
    state_payload: dict[str, Any] = Field(default_factory=dict)
    created_at: str = Field(default_factory=_utc_now_iso)


class ConversationRecord(BaseModel):
    """Tenant-, user-, and role-isolated multi-turn conversation thread."""

    conversation_id: str
    workspace_id: str
    user_id: str
    role_id: str
    title: str = ""
    session_rules: list[str] = Field(default_factory=list)
    turn_count: int = 0
    last_question: str = ""
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)


class TurnRecord(BaseModel):
    """Compacted single turn (Tool-Result Cleared: stores structured summary, NEVER raw SQL rows)."""

    turn_id: str
    conversation_id: str
    workspace_id: str
    user_id: str
    role_id: str
    turn_index: int
    question: str
    as_of_date: str
    status: str
    answer_summary: str
    resolved_period: str | None = None
    tables_used: list[str] = Field(default_factory=list)
    verified_sql: str | None = None
    trace_id: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)


class PendingClarification(BaseModel):
    """Persisted HITL pause point before SQL execution (zero side-effects before pause)."""

    clarification_id: str
    conversation_id: str
    workspace_id: str
    user_id: str
    role_id: str
    original_question: str
    as_of_date: str
    open_question_id: str | None = None
    reason: str
    options: list[str] = Field(default_factory=list)
    status: Literal["pending", "resolved"] = "pending"
    chosen_option: str | None = None
    applied_scope: Literal["session_only", "workspace_default"] | None = None
    created_at: str = Field(default_factory=_utc_now_iso)
    resolved_at: str | None = None


class TurnFeedback(BaseModel):
    """Real-user production feedback tied to a specific turn & trace for regression triage."""

    feedback_id: str
    conversation_id: str
    turn_id: str
    workspace_id: str
    user_id: str
    rating: Literal["up", "down"]
    note: str = ""
    created_at: str = Field(default_factory=_utc_now_iso)


class DashboardPin(BaseModel):
    """Pinned BI card running deterministic verified SQL directly against caller's RBAC/RLS DuckDB (0 LLM calls)."""

    pin_id: str = Field(default_factory=lambda: f"pin_{uuid.uuid4().hex[:10]}")
    workspace_id: str
    created_by: str
    title: str
    question: str = ""
    verified_sql: str
    chart_type: Literal["kpi", "bar", "line", "table"] = "table"
    unit: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)


class AgentMemoryStore:
    """Tenant-scoped SQLite store (Postgres-migration parity) for Profiles, VQR, Sessions, Clarifications & Feedback."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(self.db_path, timeout=30.0)
        con.row_factory = sqlite3.Row
        try:
            con.execute("PRAGMA synchronous=NORMAL;")
            con.execute("PRAGMA busy_timeout=30000;")
            with con:
                yield con
        finally:
            con.close()

    def _init_schema(self) -> None:
        with self._connect() as con:
            con.execute("PRAGMA journal_mode=WAL;")
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS workspace_profiles (
                    workspace_id TEXT PRIMARY KEY,
                    profile_version TEXT NOT NULL,
                    profile_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS workspace_profile_versions (
                    workspace_id TEXT NOT NULL,
                    schema_hash TEXT NOT NULL,
                    contract_version INTEGER NOT NULL,
                    profile_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (workspace_id, schema_hash, contract_version)
                );
                CREATE INDEX IF NOT EXISTS idx_wpv_ws_schema
                    ON workspace_profile_versions (workspace_id, schema_hash, contract_version);

                CREATE TABLE IF NOT EXISTS trusted_assets (
                    asset_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    schema_hash TEXT NOT NULL,
                    domain TEXT NOT NULL,
                    question_pattern TEXT NOT NULL,
                    verified_sql TEXT NOT NULL,
                    verified_by TEXT NOT NULL,
                    needs_reverification INTEGER NOT NULL DEFAULT 0,
                    required_tags_json TEXT NOT NULL DEFAULT '[]',
                    rbac_policy_version TEXT NOT NULL DEFAULT 'rbac-v0',
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_ta_ws_domain
                    ON trusted_assets (workspace_id, domain);

                CREATE TABLE IF NOT EXISTS execution_checkpoints (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trace_id TEXT NOT NULL,
                    workspace_id TEXT NOT NULL,
                    snapshot_id TEXT NOT NULL,
                    question_id TEXT NOT NULL,
                    step_index INTEGER NOT NULL,
                    stage TEXT NOT NULL,
                    state_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_ckpt_trace
                    ON execution_checkpoints (trace_id, step_index);

                CREATE TABLE IF NOT EXISTS conversations (
                    conversation_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    role_id TEXT NOT NULL,
                    title TEXT NOT NULL DEFAULT '',
                    session_rules_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_conv_ws_user
                    ON conversations (workspace_id, user_id, updated_at DESC);

                CREATE TABLE IF NOT EXISTS conversation_turns (
                    turn_id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    workspace_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    role_id TEXT NOT NULL,
                    turn_index INTEGER NOT NULL,
                    question TEXT NOT NULL,
                    as_of_date TEXT NOT NULL,
                    status TEXT NOT NULL,
                    answer_summary TEXT NOT NULL,
                    resolved_period TEXT,
                    tables_used_json TEXT NOT NULL DEFAULT '[]',
                    verified_sql TEXT,
                    trace_id TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_turns_conv_idx
                    ON conversation_turns (conversation_id, turn_index DESC);

                CREATE TABLE IF NOT EXISTS pending_clarifications (
                    clarification_id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    workspace_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    role_id TEXT NOT NULL,
                    original_question TEXT NOT NULL,
                    as_of_date TEXT NOT NULL,
                    open_question_id TEXT,
                    reason TEXT NOT NULL,
                    options_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'pending',
                    chosen_option TEXT,
                    applied_scope TEXT,
                    created_at TEXT NOT NULL,
                    resolved_at TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_clarify_conv
                    ON pending_clarifications (conversation_id, status, created_at DESC);

                CREATE TABLE IF NOT EXISTS turn_feedback (
                    feedback_id TEXT PRIMARY KEY,
                    conversation_id TEXT NOT NULL,
                    turn_id TEXT NOT NULL,
                    workspace_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    rating TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_feedback_ws
                    ON turn_feedback (workspace_id, created_at DESC);

                CREATE TABLE IF NOT EXISTS dashboard_pins (
                    pin_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    title TEXT NOT NULL,
                    question TEXT NOT NULL DEFAULT '',
                    verified_sql TEXT NOT NULL,
                    chart_type TEXT NOT NULL DEFAULT 'table',
                    unit TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_pins_ws
                    ON dashboard_pins (workspace_id, created_at DESC);
                """
            )
            # Safe forward migrations for pre-Pha 4.2 SQLite DBs
            ta_cols = {r[1] for r in con.execute("PRAGMA table_info(trusted_assets)").fetchall()}
            if "required_tags_json" not in ta_cols:
                con.execute(
                    "ALTER TABLE trusted_assets ADD COLUMN required_tags_json TEXT NOT NULL DEFAULT '[]'"
                )
            if "rbac_policy_version" not in ta_cols:
                con.execute(
                    "ALTER TABLE trusted_assets ADD COLUMN rbac_policy_version TEXT NOT NULL DEFAULT 'rbac-v0'"
                )
            turn_cols = {r[1] for r in con.execute("PRAGMA table_info(conversation_turns)").fetchall()}
            if "verified_sql" not in turn_cols:
                con.execute("ALTER TABLE conversation_turns ADD COLUMN verified_sql TEXT")
            conv_cols = {r[1] for r in con.execute("PRAGMA table_info(conversations)").fetchall()}
            if "title" not in conv_cols:
                con.execute("ALTER TABLE conversations ADD COLUMN title TEXT NOT NULL DEFAULT ''")

    # --- Workspace Semantic Contracts ---

    def save_profile(self, profile: WorkspaceProfile) -> None:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO workspace_profiles (workspace_id, profile_version, profile_json, updated_at)
                VALUES (?, ?, ?, ?)
                """,
                (profile.workspace_id, profile.profile_version, profile.model_dump_json(), now),
            )
            con.execute(
                """
                INSERT OR REPLACE INTO workspace_profile_versions (
                    workspace_id, schema_hash, contract_version, profile_json, updated_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    profile.workspace_id,
                    profile.schema_hash or "",
                    profile.contract_version,
                    profile.model_dump_json(),
                    now,
                ),
            )

    def list_profile_versions(
        self,
        workspace_id: str,
        *,
        schema_hash: str | None = None,
    ) -> list[WorkspaceProfile]:
        with self._connect() as con:
            if schema_hash is None:
                rows = con.execute(
                    "SELECT profile_json FROM workspace_profile_versions "
                    "WHERE workspace_id = ? ORDER BY contract_version",
                    (workspace_id,),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT profile_json FROM workspace_profile_versions "
                    "WHERE workspace_id = ? AND schema_hash = ? ORDER BY contract_version",
                    (workspace_id, schema_hash),
                ).fetchall()
        return [WorkspaceProfile.model_validate_json(row["profile_json"]) for row in rows]

    def get_profile(
        self,
        workspace_id: str,
        *,
        current_schema_hash: str | None = None,
    ) -> WorkspaceProfile | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT profile_json FROM workspace_profiles WHERE workspace_id = ?",
                (workspace_id,),
            ).fetchone()
        if not row:
            return None
        profile = WorkspaceProfile.model_validate_json(row["profile_json"])
        if current_schema_hash is not None and profile.schema_hash != current_schema_hash:
            return None
        return profile

    # --- RBAC-Scoped Verified Query Repository (Trusted Assets) ---

    def save_trusted_asset(self, asset: TrustedAsset) -> None:
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO trusted_assets (
                    asset_id, workspace_id, schema_hash, domain, question_pattern,
                    verified_sql, verified_by, needs_reverification,
                    required_tags_json, rbac_policy_version, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    asset.asset_id,
                    asset.workspace_id,
                    asset.schema_hash,
                    asset.domain,
                    asset.question_pattern,
                    asset.verified_sql,
                    asset.verified_by,
                    1 if asset.needs_reverification else 0,
                    json.dumps(asset.required_tags, ensure_ascii=False),
                    asset.rbac_policy_version,
                    _utc_now_iso(),
                ),
            )

    def find_trusted_assets(
        self,
        workspace_id: str,
        domains: list[str] | None = None,
        *,
        current_schema_hash: str | None = None,
        principal: Principal | None = None,
    ) -> list[TrustedAsset]:
        with self._connect() as con:
            if domains:
                placeholders = ", ".join("?" for _ in domains)
                rows = con.execute(
                    f"""
                    SELECT asset_id, workspace_id, schema_hash, domain, question_pattern,
                           verified_sql, verified_by, needs_reverification,
                           required_tags_json, rbac_policy_version
                    FROM trusted_assets
                    WHERE workspace_id = ? AND domain IN ({placeholders}) AND needs_reverification = 0
                    """,
                    [workspace_id, *domains],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT asset_id, workspace_id, schema_hash, domain, question_pattern,
                           verified_sql, verified_by, needs_reverification,
                           required_tags_json, rbac_policy_version
                    FROM trusted_assets
                    WHERE workspace_id = ? AND needs_reverification = 0
                    """,
                    [workspace_id],
                ).fetchall()
        results: list[TrustedAsset] = []
        for r in rows:
            if current_schema_hash and r["schema_hash"] != current_schema_hash:
                continue
            req_tags = json.loads(r["required_tags_json"] or "[]")
            pol_ver = str(r["rbac_policy_version"] or "rbac-v0")
            # Zero-Trust VQR isolation: non-owners ONLY receive VQR entries whose policy version
            # matches AND every required tag is explicitly allowed for their role!
            if principal is not None and not principal.is_owner:
                if pol_ver != principal.rbac_policy_version:
                    continue
                if not principal.can_access_tags(req_tags):
                    continue
            results.append(
                TrustedAsset(
                    asset_id=r["asset_id"],
                    workspace_id=r["workspace_id"],
                    schema_hash=r["schema_hash"],
                    domain=r["domain"],
                    question_pattern=r["question_pattern"],
                    verified_sql=r["verified_sql"],
                    verified_by=r["verified_by"],
                    needs_reverification=bool(r["needs_reverification"]),
                    required_tags=req_tags,
                    rbac_policy_version=pol_ver,
                )
            )
        return results

    def flag_assets_stale_on_drift(self, workspace_id: str, new_schema_hash: str) -> int:
        with self._connect() as con:
            cur = con.execute(
                """
                UPDATE trusted_assets
                SET needs_reverification = 1
                WHERE workspace_id = ? AND schema_hash != ?
                """,
                (workspace_id, new_schema_hash),
            )
            return cur.rowcount

    def list_all_trusted_assets(self, workspace_id: str) -> list[TrustedAsset]:
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT asset_id, workspace_id, schema_hash, domain, question_pattern,
                       verified_sql, verified_by, needs_reverification,
                       required_tags_json, rbac_policy_version
                FROM trusted_assets
                WHERE workspace_id = ?
                ORDER BY created_at DESC
                """,
                (workspace_id,),
            ).fetchall()
        return [
            TrustedAsset(
                asset_id=r["asset_id"],
                workspace_id=r["workspace_id"],
                schema_hash=r["schema_hash"],
                domain=r["domain"],
                question_pattern=r["question_pattern"],
                verified_sql=r["verified_sql"],
                verified_by=r["verified_by"],
                needs_reverification=bool(r["needs_reverification"]),
                required_tags=json.loads(r["required_tags_json"] or "[]"),
                rbac_policy_version=str(r["rbac_policy_version"] or "rbac-v0"),
            )
            for r in rows
        ]

    def delete_trusted_asset(self, workspace_id: str, asset_id: str) -> bool:
        with self._connect() as con:
            cur = con.execute(
                "DELETE FROM trusted_assets WHERE workspace_id = ? AND asset_id = ?",
                (workspace_id, asset_id),
            )
            return cur.rowcount > 0

    def set_trusted_asset_status(
        self,
        *,
        workspace_id: str,
        asset_id: str,
        needs_reverification: bool,
        schema_hash: str | None = None,
    ) -> None:
        with self._connect() as con:
            if schema_hash is not None:
                con.execute(
                    """
                    UPDATE trusted_assets
                    SET needs_reverification = ?, schema_hash = ?
                    WHERE workspace_id = ? AND asset_id = ?
                    """,
                    (1 if needs_reverification else 0, schema_hash, workspace_id, asset_id),
                )
            else:
                con.execute(
                    """
                    UPDATE trusted_assets
                    SET needs_reverification = ?
                    WHERE workspace_id = ? AND asset_id = ?
                    """,
                    (1 if needs_reverification else 0, workspace_id, asset_id),
                )

    # --- Dashboard Pinned BI Cards ---

    def save_dashboard_pin(self, pin: DashboardPin) -> DashboardPin:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO dashboard_pins (
                    pin_id, workspace_id, created_by, title, question,
                    verified_sql, chart_type, unit, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pin.pin_id,
                    pin.workspace_id,
                    pin.created_by,
                    pin.title[:160],
                    pin.question[:500],
                    pin.verified_sql,
                    pin.chart_type,
                    pin.unit,
                    pin.created_at,
                    now,
                ),
            )
        return pin.model_copy(update={"updated_at": now})

    def list_dashboard_pins(self, workspace_id: str) -> list[DashboardPin]:
        with self._connect() as con:
            rows = con.execute(
                "SELECT * FROM dashboard_pins WHERE workspace_id = ? ORDER BY created_at DESC",
                (workspace_id,),
            ).fetchall()
        return [
            DashboardPin(
                pin_id=str(r["pin_id"]),
                workspace_id=str(r["workspace_id"]),
                created_by=str(r["created_by"]),
                title=str(r["title"]),
                question=str(r["question"] or ""),
                verified_sql=str(r["verified_sql"]),
                chart_type=r["chart_type"],
                unit=r["unit"],
                created_at=str(r["created_at"]),
                updated_at=str(r["updated_at"]),
            )
            for r in rows
        ]

    def get_dashboard_pin(self, workspace_id: str, pin_id: str) -> DashboardPin | None:
        with self._connect() as con:
            r = con.execute(
                "SELECT * FROM dashboard_pins WHERE workspace_id = ? AND pin_id = ?",
                (workspace_id, pin_id),
            ).fetchone()
        if r is None:
            return None
        return DashboardPin(
            pin_id=str(r["pin_id"]),
            workspace_id=str(r["workspace_id"]),
            created_by=str(r["created_by"]),
            title=str(r["title"]),
            question=str(r["question"] or ""),
            verified_sql=str(r["verified_sql"]),
            chart_type=r["chart_type"],
            unit=r["unit"],
            created_at=str(r["created_at"]),
            updated_at=str(r["updated_at"]),
        )

    def delete_dashboard_pin(self, workspace_id: str, pin_id: str) -> bool:
        with self._connect() as con:
            cur = con.execute(
                "DELETE FROM dashboard_pins WHERE workspace_id = ? AND pin_id = ?",
                (workspace_id, pin_id),
            )
            return cur.rowcount > 0

    # --- Multi-Turn Conversations & Compacted Turns (Tool-Result Cleared) ---

    def get_or_create_conversation(
        self,
        *,
        conversation_id: str,
        principal: Principal,
    ) -> ConversationRecord:
        now = _utc_now_iso()
        with self._connect() as con:
            row = con.execute(
                "SELECT * FROM conversations WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
            if row is not None:
                if (
                    row["workspace_id"] != principal.workspace_id
                    or row["user_id"] != principal.user_id
                    or row["role_id"] != principal.role_id
                ):
                    raise PermissionError(
                        f"Conversation {conversation_id!r} does not belong to caller "
                        f"({principal.workspace_id}/{principal.user_id}/{principal.role_id})."
                    )
                return ConversationRecord(
                    conversation_id=row["conversation_id"],
                    workspace_id=row["workspace_id"],
                    user_id=row["user_id"],
                    role_id=row["role_id"],
                    title=str(row["title"] or ""),
                    session_rules=json.loads(row["session_rules_json"] or "[]"),
                    created_at=row["created_at"],
                    updated_at=row["updated_at"],
                )
            con.execute(
                """
                INSERT INTO conversations (
                    conversation_id, workspace_id, user_id, role_id, title, session_rules_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, '', '[]', ?, ?)
                """,
                (conversation_id, principal.workspace_id, principal.user_id, principal.role_id, now, now),
            )
            return ConversationRecord(
                conversation_id=conversation_id,
                workspace_id=principal.workspace_id,
                user_id=principal.user_id,
                role_id=principal.role_id,
                title="",
                session_rules=[],
                created_at=now,
                updated_at=now,
            )

    def add_session_rule(
        self,
        *,
        conversation_id: str,
        principal: Principal,
        rule_text: str,
    ) -> ConversationRecord:
        conv = self.get_or_create_conversation(conversation_id=conversation_id, principal=principal)
        rules = list(conv.session_rules)
        cleaned = rule_text.strip()
        if cleaned and cleaned not in rules:
            rules.append(cleaned)
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                "UPDATE conversations SET session_rules_json = ?, updated_at = ? WHERE conversation_id = ?",
                (json.dumps(rules, ensure_ascii=False), now, conversation_id),
            )
        return conv.model_copy(update={"session_rules": rules, "updated_at": now})

    def append_turn(
        self,
        *,
        conversation_id: str,
        principal: Principal,
        question: str,
        as_of_date: str,
        status: str,
        answer_summary: str,
        resolved_period: str | None = None,
        tables_used: list[str] | None = None,
        verified_sql: str | None = None,
        trace_id: str | None = None,
    ) -> TurnRecord:
        self.get_or_create_conversation(conversation_id=conversation_id, principal=principal)
        now = _utc_now_iso()
        turn_id = f"turn_{uuid.uuid4().hex[:12]}"
        with self._connect() as con:
            row = con.execute(
                "SELECT COALESCE(MAX(turn_index), 0) AS max_idx FROM conversation_turns WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
            next_idx = int(row["max_idx"]) + 1
            con.execute(
                """
                INSERT INTO conversation_turns (
                    turn_id, conversation_id, workspace_id, user_id, role_id,
                    turn_index, question, as_of_date, status, answer_summary,
                    resolved_period, tables_used_json, verified_sql, trace_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    turn_id,
                    conversation_id,
                    principal.workspace_id,
                    principal.user_id,
                    principal.role_id,
                    next_idx,
                    question,
                    as_of_date,
                    status,
                    answer_summary[:800],
                    resolved_period,
                    json.dumps(tables_used or [], ensure_ascii=False),
                    verified_sql,
                    trace_id,
                    now,
                ),
            )
            con.execute(
                """
                UPDATE conversations
                SET updated_at = ?,
                    title = CASE WHEN COALESCE(title, '') = '' THEN ? ELSE title END
                WHERE conversation_id = ?
                """,
                (now, question.strip()[:100], conversation_id),
            )
        return TurnRecord(
            turn_id=turn_id,
            conversation_id=conversation_id,
            workspace_id=principal.workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            turn_index=next_idx,
            question=question,
            as_of_date=as_of_date,
            status=status,
            answer_summary=answer_summary[:800],
            resolved_period=resolved_period,
            tables_used=list(tables_used or []),
            verified_sql=verified_sql,
            trace_id=trace_id,
            created_at=now,
        )

    def list_recent_turns(
        self,
        *,
        conversation_id: str,
        principal: Principal,
        limit: int = 5,
    ) -> list[TurnRecord]:
        self.get_or_create_conversation(conversation_id=conversation_id, principal=principal)
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT * FROM conversation_turns
                WHERE conversation_id = ? AND workspace_id = ? AND user_id = ? AND role_id = ?
                ORDER BY turn_index DESC
                LIMIT ?
                """,
                (conversation_id, principal.workspace_id, principal.user_id, principal.role_id, limit),
            ).fetchall()
        ordered = list(reversed(rows))
        return [
            TurnRecord(
                turn_id=r["turn_id"],
                conversation_id=r["conversation_id"],
                workspace_id=r["workspace_id"],
                user_id=r["user_id"],
                role_id=r["role_id"],
                turn_index=int(r["turn_index"]),
                question=r["question"],
                as_of_date=r["as_of_date"],
                status=r["status"],
                answer_summary=r["answer_summary"],
                resolved_period=r["resolved_period"],
                tables_used=json.loads(r["tables_used_json"] or "[]"),
                verified_sql=r["verified_sql"],
                trace_id=r["trace_id"],
                created_at=r["created_at"],
            )
            for r in ordered
        ]

    def list_conversations(
        self,
        *,
        principal: Principal,
        limit: int = 50,
    ) -> list[ConversationRecord]:
        """List saved conversation threads strictly scoped to (workspace_id, user_id, role_id)."""
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT c.*,
                       COUNT(t.turn_id) AS turn_count,
                       (SELECT t2.question FROM conversation_turns t2
                        WHERE t2.conversation_id = c.conversation_id
                        ORDER BY t2.turn_index DESC LIMIT 1) AS last_question
                FROM conversations c
                LEFT JOIN conversation_turns t ON t.conversation_id = c.conversation_id
                WHERE c.workspace_id = ? AND c.user_id = ? AND c.role_id = ?
                GROUP BY c.conversation_id
                ORDER BY c.updated_at DESC
                LIMIT ?
                """,
                (principal.workspace_id, principal.user_id, principal.role_id, limit),
            ).fetchall()
        return [
            ConversationRecord(
                conversation_id=str(r["conversation_id"]),
                workspace_id=str(r["workspace_id"]),
                user_id=str(r["user_id"]),
                role_id=str(r["role_id"]),
                title=str(r["title"] or r["last_question"] or "Cuộc trò chuyện mới")[:100],
                session_rules=json.loads(r["session_rules_json"] or "[]"),
                turn_count=int(r["turn_count"] or 0),
                last_question=str(r["last_question"] or ""),
                created_at=str(r["created_at"]),
                updated_at=str(r["updated_at"]),
            )
            for r in rows
        ]

    def delete_conversation(
        self,
        *,
        conversation_id: str,
        principal: Principal,
    ) -> bool:
        """Delete a conversation and all its turns/clarifications strictly for the owning principal."""
        with self._connect() as con:
            row = con.execute(
                "SELECT workspace_id, user_id, role_id FROM conversations WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
            if row is None:
                return False
            if (
                row["workspace_id"] != principal.workspace_id
                or row["user_id"] != principal.user_id
                or row["role_id"] != principal.role_id
            ):
                raise PermissionError(f"Conversation {conversation_id!r} does not belong to caller.")
            con.execute("DELETE FROM conversation_turns WHERE conversation_id = ?", (conversation_id,))
            con.execute("DELETE FROM pending_clarifications WHERE conversation_id = ?", (conversation_id,))
            con.execute("DELETE FROM conversations WHERE conversation_id = ?", (conversation_id,))
            return True

    # --- Pending Clarifications (HITL Pause / Resume) ---

    def save_pending_clarification(self, item: PendingClarification) -> PendingClarification:
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO pending_clarifications (
                    clarification_id, conversation_id, workspace_id, user_id, role_id,
                    original_question, as_of_date, open_question_id, reason, options_json,
                    status, chosen_option, applied_scope, created_at, resolved_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item.clarification_id,
                    item.conversation_id,
                    item.workspace_id,
                    item.user_id,
                    item.role_id,
                    item.original_question,
                    item.as_of_date,
                    item.open_question_id,
                    item.reason,
                    json.dumps(item.options, ensure_ascii=False),
                    item.status,
                    item.chosen_option,
                    item.applied_scope,
                    item.created_at,
                    item.resolved_at,
                ),
            )
        return item

    def get_pending_clarification(
        self,
        *,
        clarification_id: str,
        principal: Principal,
    ) -> PendingClarification | None:
        with self._connect() as con:
            r = con.execute(
                "SELECT * FROM pending_clarifications WHERE clarification_id = ?",
                (clarification_id,),
            ).fetchone()
        if r is None:
            return None
        if (
            r["workspace_id"] != principal.workspace_id
            or r["user_id"] != principal.user_id
            or r["role_id"] != principal.role_id
        ):
            raise PermissionError(
                f"Clarification {clarification_id!r} does not belong to caller."
            )
        return PendingClarification(
            clarification_id=r["clarification_id"],
            conversation_id=r["conversation_id"],
            workspace_id=r["workspace_id"],
            user_id=r["user_id"],
            role_id=r["role_id"],
            original_question=r["original_question"],
            as_of_date=r["as_of_date"],
            open_question_id=r["open_question_id"],
            reason=r["reason"],
            options=json.loads(r["options_json"] or "[]"),
            status=r["status"],
            chosen_option=r["chosen_option"],
            applied_scope=r["applied_scope"],
            created_at=r["created_at"],
            resolved_at=r["resolved_at"],
        )

    def mark_clarification_resolved(
        self,
        *,
        clarification_id: str,
        chosen_option: str,
        applied_scope: Literal["session_only", "workspace_default"],
    ) -> None:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                UPDATE pending_clarifications
                SET status = 'resolved', chosen_option = ?, applied_scope = ?, resolved_at = ?
                WHERE clarification_id = ?
                """,
                (chosen_option, applied_scope, now, clarification_id),
            )

    # --- Real-User Production Feedback ---

    def save_feedback(
        self,
        *,
        conversation_id: str,
        turn_id: str,
        principal: Principal,
        rating: Literal["up", "down"],
        note: str = "",
    ) -> TurnFeedback:
        self.get_or_create_conversation(conversation_id=conversation_id, principal=principal)
        fb = TurnFeedback(
            feedback_id=f"fb_{uuid.uuid4().hex[:12]}",
            conversation_id=conversation_id,
            turn_id=turn_id,
            workspace_id=principal.workspace_id,
            user_id=principal.user_id,
            rating=rating,
            note=note[:1000],
        )
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO turn_feedback (
                    feedback_id, conversation_id, turn_id, workspace_id, user_id, rating, note, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    fb.feedback_id,
                    fb.conversation_id,
                    fb.turn_id,
                    fb.workspace_id,
                    fb.user_id,
                    fb.rating,
                    fb.note,
                    fb.created_at,
                ),
            )
        return fb

    def promote_turn_to_vqr(
        self,
        *,
        turn_id: str,
        principal: Principal,
        schema_hash: str,
        required_tags: list[str] | None = None,
        domain: str = "general",
    ) -> TrustedAsset | None:
        """Closed-loop learning: promote an owner-approved verified SQL turn into the RBAC-scoped VQR."""
        if not principal.can_approve_workspace_rules:
            raise PermissionError("Only workspace owners/admins may promote turns to the Verified Query Repository.")
        with self._connect() as con:
            r = con.execute(
                "SELECT * FROM conversation_turns WHERE turn_id = ? AND workspace_id = ?",
                (turn_id, principal.workspace_id),
            ).fetchone()
        if r is None or not r["verified_sql"] or r["status"] != "answered":
            return None
        # Fail-closed tag assignment: if caller didn't specify explicit approved tags, restrict to owner_only!
        tags = list(required_tags) if required_tags else ["owner_only"]
        asset = TrustedAsset(
            asset_id=f"vqr_{uuid.uuid4().hex[:12]}",
            workspace_id=principal.workspace_id,
            schema_hash=schema_hash,
            domain=domain,
            question_pattern=str(r["question"]),
            verified_sql=str(r["verified_sql"]),
            verified_by=f"owner:{principal.user_id}",
            required_tags=tags,
            rbac_policy_version=principal.rbac_policy_version,
        )
        self.save_trusted_asset(asset)
        return asset

    def list_feedback(self, workspace_id: str, limit: int = 50) -> list[TurnFeedback]:
        with self._connect() as con:
            rows = con.execute(
                "SELECT * FROM turn_feedback WHERE workspace_id = ? ORDER BY created_at DESC LIMIT ?",
                (workspace_id, limit),
            ).fetchall()
        return [
            TurnFeedback(
                feedback_id=r["feedback_id"],
                conversation_id=r["conversation_id"],
                turn_id=r["turn_id"],
                workspace_id=r["workspace_id"],
                user_id=r["user_id"],
                rating=r["rating"],
                note=r["note"],
                created_at=r["created_at"],
            )
            for r in rows
        ]

    # --- Execution Checkpoints & GDPR Purge ---

    def save_checkpoint(self, ckpt: ExecutionCheckpoint) -> None:
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO execution_checkpoints (
                    trace_id, workspace_id, snapshot_id, question_id, step_index, stage, state_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ckpt.trace_id,
                    ckpt.workspace_id,
                    ckpt.snapshot_id,
                    ckpt.question_id,
                    ckpt.step_index,
                    ckpt.stage,
                    json.dumps(ckpt.state_payload, ensure_ascii=False),
                    ckpt.created_at,
                ),
            )

    def load_checkpoints(self, trace_id: str) -> list[ExecutionCheckpoint]:
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT trace_id, workspace_id, snapshot_id, question_id, step_index, stage, state_json, created_at
                FROM execution_checkpoints
                WHERE trace_id = ?
                ORDER BY step_index ASC, id ASC
                """,
                (trace_id,),
            ).fetchall()
        return [
            ExecutionCheckpoint(
                trace_id=r["trace_id"],
                workspace_id=r["workspace_id"],
                snapshot_id=r["snapshot_id"],
                question_id=r["question_id"],
                step_index=r["step_index"],
                stage=r["stage"],
                state_payload=json.loads(r["state_json"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def delete_workspace(self, workspace_id: str) -> dict[str, int]:
        """Hard-delete all profiles, VQR, checkpoints, sessions, turns, clarifications, and feedback (GDPR purge)."""
        with self._connect() as con:
            c_prof = con.execute("DELETE FROM workspace_profiles WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_pver = con.execute(
                "DELETE FROM workspace_profile_versions WHERE workspace_id = ?", (workspace_id,)
            ).rowcount
            c_ta = con.execute("DELETE FROM trusted_assets WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_ck = con.execute("DELETE FROM execution_checkpoints WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_conv = con.execute("DELETE FROM conversations WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_turn = con.execute("DELETE FROM conversation_turns WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_clar = con.execute(
                "DELETE FROM pending_clarifications WHERE workspace_id = ?", (workspace_id,)
            ).rowcount
            c_fb = con.execute("DELETE FROM turn_feedback WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_pins = con.execute("DELETE FROM dashboard_pins WHERE workspace_id = ?", (workspace_id,)).rowcount
        return {
            "profiles": int(c_prof),
            "profile_versions": int(c_pver),
            "trusted_assets": int(c_ta),
            "checkpoints": int(c_ck),
            "conversations": int(c_conv),
            "turns": int(c_turn),
            "clarifications": int(c_clar),
            "feedback": int(c_fb),
            "dashboard_pins": int(c_pins),
        }
