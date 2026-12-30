-- DataMate Pha 4.2: Multi-Turn Sessions, Clarify-Resume, Feedback & RBAC-Scoped VQR (PostgreSQL 16+)

CREATE TABLE IF NOT EXISTS workspace_profiles (
    workspace_id    TEXT PRIMARY KEY,
    profile_version TEXT NOT NULL,
    profile_json    JSONB NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS workspace_profile_versions (
    workspace_id     TEXT NOT NULL,
    schema_hash      TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    profile_json     JSONB NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (workspace_id, schema_hash, contract_version)
);

CREATE TABLE IF NOT EXISTS trusted_assets (
    asset_id             TEXT PRIMARY KEY,
    workspace_id         TEXT NOT NULL,
    schema_hash          TEXT NOT NULL,
    domain               TEXT NOT NULL,
    question_pattern     TEXT NOT NULL,
    verified_sql         TEXT NOT NULL,
    verified_by          TEXT NOT NULL,
    needs_reverification BOOLEAN NOT NULL DEFAULT FALSE,
    required_tags_json   JSONB NOT NULL DEFAULT '[]'::jsonb,
    rbac_policy_version  TEXT NOT NULL DEFAULT 'rbac-v0',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_pg_ta_ws_domain
    ON trusted_assets (workspace_id, domain);

CREATE TABLE IF NOT EXISTS conversations (
    conversation_id    TEXT PRIMARY KEY,
    workspace_id       TEXT NOT NULL,
    user_id            TEXT NOT NULL,
    role_id            TEXT NOT NULL,
    session_rules_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_pg_conv_ws_user
    ON conversations (workspace_id, user_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS conversation_turns (
    turn_id          TEXT PRIMARY KEY,
    conversation_id  TEXT NOT NULL REFERENCES conversations(conversation_id) ON DELETE CASCADE,
    workspace_id     TEXT NOT NULL,
    user_id          TEXT NOT NULL,
    role_id          TEXT NOT NULL,
    turn_index       INTEGER NOT NULL,
    question         TEXT NOT NULL,
    as_of_date       TEXT NOT NULL,
    status           TEXT NOT NULL,
    answer_summary   TEXT NOT NULL,
    resolved_period  TEXT,
    tables_used_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    verified_sql     TEXT,
    trace_id         TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_pg_turns_conv_idx
    ON conversation_turns (conversation_id, turn_index DESC);

CREATE TABLE IF NOT EXISTS pending_clarifications (
    clarification_id  TEXT PRIMARY KEY,
    conversation_id   TEXT NOT NULL REFERENCES conversations(conversation_id) ON DELETE CASCADE,
    workspace_id      TEXT NOT NULL,
    user_id           TEXT NOT NULL,
    role_id           TEXT NOT NULL,
    original_question TEXT NOT NULL,
    as_of_date        TEXT NOT NULL,
    open_question_id  TEXT,
    reason            TEXT NOT NULL,
    options_json      JSONB NOT NULL DEFAULT '[]'::jsonb,
    status            TEXT NOT NULL DEFAULT 'pending',
    chosen_option     TEXT,
    applied_scope     TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_pg_clarify_conv
    ON pending_clarifications (conversation_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS turn_feedback (
    feedback_id     TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id) ON DELETE CASCADE,
    turn_id         TEXT NOT NULL,
    workspace_id    TEXT NOT NULL,
    user_id         TEXT NOT NULL,
    rating          TEXT NOT NULL CHECK (rating IN ('up', 'down')),
    note            TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_pg_feedback_ws
    ON turn_feedback (workspace_id, created_at DESC);
