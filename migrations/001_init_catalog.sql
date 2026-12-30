-- DataMate Production Catalog Schema (PostgreSQL 16+)
-- Applied idempotently by PostgresCatalogStore via _dm_schema_migrations tracking table.

CREATE TABLE IF NOT EXISTS ingest_jobs (
    job_id          TEXT PRIMARY KEY,
    workspace_id    TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    trace_id        TEXT NOT NULL,
    parser_version  TEXT NOT NULL,
    state           TEXT NOT NULL,
    snapshot_id     TEXT,
    error_code      TEXT,
    error_message   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ingest_jobs_ws_created
    ON ingest_jobs (workspace_id, created_at DESC);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id     TEXT PRIMARY KEY,
    workspace_id    TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    parser_version  TEXT NOT NULL,
    schema_hash     TEXT NOT NULL,
    publish_status  TEXT NOT NULL DEFAULT 'staging',
    manifest_json   JSONB NOT NULL,
    dq_report_json  JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workspace_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_snapshots_ws_created
    ON snapshots (workspace_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_snapshots_ws_status
    ON snapshots (workspace_id, publish_status);

CREATE TABLE IF NOT EXISTS workspace_pointers (
    workspace_id         TEXT PRIMARY KEY,
    active_snapshot_id   TEXT NOT NULL REFERENCES snapshots(snapshot_id) ON DELETE RESTRICT,
    previous_snapshot_id TEXT REFERENCES snapshots(snapshot_id) ON DELETE SET NULL,
    published_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS publish_audit_log (
    id               BIGSERIAL PRIMARY KEY,
    workspace_id     TEXT NOT NULL,
    action           TEXT NOT NULL,
    from_snapshot_id TEXT,
    to_snapshot_id   TEXT,
    reason           TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_publish_audit_ws_created
    ON publish_audit_log (workspace_id, created_at DESC);
