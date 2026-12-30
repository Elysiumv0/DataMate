# Security Architecture & Policy

## Defense-in-Depth Model for Agentic Queries

DataMate treats LLM-generated SQL and Python code as **untrusted input** and enforces data access at the engine and sandbox layers rather than relying on system prompts alone:

1. **Physical Per-Role DuckDB Isolation (Column-Level TBAC):**
   - DuckDB does not provide native `GRANT` / user-role access control. During snapshot publishing, DataMate materializes separate read-only DuckDB databases per role, physically omitting unauthorized columns and tables (fail-closed for unreviewed columns).
2. **Detached In-Memory Row-Level Security (RLS):**
   - For row-scoped principals, DataMate materializes row-filtered tables into an ephemeral `:memory:` DuckDB instance, explicitly executes `DETACH` on the source database, verifies `PRAGMA database_list == ["memory"]`, and locks `enable_external_access=false` before exposing the connection.
3. **AST & Execution Sandboxing:**
   - Read-only SQL validation via SQLGlot AST (blocks DDL/DML, `ATTACH`, external file readers such as `read_parquet`/`read_csv`, and physical-table `CROSS JOIN`).
   - Hard query timeout interrupts (`8s` default) via `con.interrupt()`.
   - Python sandbox AST import/call denylist running in an isolated subprocess.
4. **Secret Hygiene:**
   - External connector credentials are encrypted at rest via Encrypt-then-MAC (`SecretBox`) and masked in API responses.
   - No API keys, tenant databases, or runtime snapshots are tracked in version control.

## Reporting a Vulnerability

If you discover a security issue (e.g., RBAC/RLS bypass, SQL AST escape, or Python sandbox breakout), please open a private security advisory on GitHub or email `n.quang.minh.011204@gmail.com` with a minimal reproduction case.
