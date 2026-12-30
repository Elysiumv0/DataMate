"""Production Self-Hosted Authentication, HS256 JWT, Workspaces & Team RBAC/RLS Membership Store.

Security properties:
- Passwords hashed with `hashlib.scrypt` (N=16384, r=8, p=1) + random 16-byte salt + constant-time verify.
- HS256 JWT tokens signed with secret from `DATAMATE_JWT_SECRET` (or auto-generated persisted 256-bit key
  for local/dev instances; never hardcoded).
- Zero-Trust live lookup on every request: `resolve_jwt()` fetches the caller's CURRENT workspace membership
  and active RBAC policy version from DB, so role downgrades, RLS changes, or member removals take effect
  immediately without waiting for token expiration.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from fastapi import HTTPException
from pydantic import BaseModel, Field, SecretStr

from datamate.core.contracts.security import Principal
from datamate.core.text import slugify_identifier

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_ROLE_DEFAULT_TAGS: dict[str, list[str]] = {
    "owner": ["public_ops", "financial_sensitive", "pii", "hr_payroll"],
    "analyst": ["public_ops", "financial_sensitive"],
    "operator": ["public_ops"],
}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    pad = "=" * ((4 - len(segment) % 4) % 4)
    return base64.urlsafe_b64decode(segment + pad)


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32)
    return f"scrypt$16384$8$1${_b64url_encode(salt)}${_b64url_encode(dk)}"


def verify_password(password: str, encoded: str) -> bool:
    try:
        scheme, n_s, r_s, p_s, salt_b64, dk_b64 = encoded.split("$")
        if scheme != "scrypt":
            return False
        salt = _b64url_decode(salt_b64)
        expected = _b64url_decode(dk_b64)
        actual = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=int(n_s),
            r=int(r_s),
            p=int(p_s),
            dklen=len(expected),
        )
        return hmac.compare_digest(actual, expected)
    except Exception:
        return False


class UserRecord(BaseModel):
    user_id: str
    email: str
    display_name: str
    is_active: bool = True
    created_at: str = Field(default_factory=_utc_now_iso)


class WorkspaceRecord(BaseModel):
    workspace_id: str
    name: str
    created_by: str
    created_at: str = Field(default_factory=_utc_now_iso)


class MemberRecord(BaseModel):
    workspace_id: str
    user_id: str
    email: str
    display_name: str
    role_id: str
    is_owner: bool = False
    allowed_tags: list[str] = Field(default_factory=lambda: ["public_ops"])
    row_filters: dict[str, list[str]] = Field(default_factory=dict)
    can_approve_workspace_rules: bool = False
    ui_can_view_sql: bool = False
    allow_python_sandbox: bool = True
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)


def _load_or_create_jwt_secret(data_root: Path, explicit_secret: SecretStr | None = None) -> bytes:
    if explicit_secret is not None:
        return explicit_secret.get_secret_value().encode("utf-8")
    env_val = os.getenv("DATAMATE_JWT_SECRET", "").strip()
    if env_val:
        return env_val.encode("utf-8")
    secret_file = data_root / ".jwt_secret"
    secret_file.parent.mkdir(parents=True, exist_ok=True)
    if secret_file.is_file():
        return secret_file.read_text(encoding="utf-8").strip().encode("utf-8")
    generated = secrets.token_urlsafe(48)
    secret_file.write_text(generated, encoding="utf-8")
    return generated.encode("utf-8")


class AuthService:
    """Self-hosted user auth, HS256 JWT issuance/verification, and workspace team/RLS management."""

    def __init__(
        self,
        db_path: Path,
        *,
        jwt_secret: SecretStr | None = None,
        token_ttl_seconds: int = 86_400,
    ) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._secret_bytes = _load_or_create_jwt_secret(db_path.parent, jwt_secret)
        self.token_ttl_seconds = token_ttl_seconds
        self._init_schema()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(self.db_path, timeout=30.0)
        con.row_factory = sqlite3.Row
        try:
            con.execute("PRAGMA synchronous=NORMAL;")
            con.execute("PRAGMA busy_timeout=30000;")
            con.execute("PRAGMA foreign_keys=ON;")
            with con:
                yield con
        finally:
            con.close()

    def _init_schema(self) -> None:
        with self._connect() as con:
            con.execute("PRAGMA journal_mode=WAL;")
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    email TEXT NOT NULL UNIQUE,
                    display_name TEXT NOT NULL,
                    password_hash TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS workspaces (
                    workspace_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS workspace_memberships (
                    workspace_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    role_id TEXT NOT NULL,
                    is_owner INTEGER NOT NULL DEFAULT 0,
                    allowed_tags_json TEXT NOT NULL DEFAULT '["public_ops"]',
                    row_filters_json TEXT NOT NULL DEFAULT '{}',
                    can_approve_workspace_rules INTEGER NOT NULL DEFAULT 0,
                    ui_can_view_sql INTEGER NOT NULL DEFAULT 0,
                    allow_python_sandbox INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (workspace_id, user_id),
                    FOREIGN KEY (workspace_id) REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
                );
                CREATE INDEX IF NOT EXISTS idx_wm_user ON workspace_memberships (user_id);

                CREATE TABLE IF NOT EXISTS revoked_tokens (
                    jti TEXT PRIMARY KEY,
                    revoked_at TEXT NOT NULL
                );
                """
            )

    # --- JWT Helpers ---

    def issue_token(self, *, user_id: str, workspace_id: str, email: str) -> str:
        now = int(time.time())
        header = {"alg": "HS256", "typ": "JWT"}
        payload = {
            "sub": user_id,
            "ws": workspace_id,
            "email": email,
            "jti": uuid.uuid4().hex,
            "iat": now,
            "exp": now + self.token_ttl_seconds,
        }
        h_seg = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
        p_seg = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        signing_input = f"{h_seg}.{p_seg}".encode("ascii")
        sig = hmac.new(self._secret_bytes, signing_input, hashlib.sha256).digest()
        return f"{h_seg}.{p_seg}.{_b64url_encode(sig)}"

    def decode_token(self, token: str) -> dict[str, Any]:
        parts = token.split(".")
        if len(parts) != 3:
            raise ValueError("Malformed JWT.")
        h_seg, p_seg, sig_seg = parts
        signing_input = f"{h_seg}.{p_seg}".encode("ascii")
        expected_sig = hmac.new(self._secret_bytes, signing_input, hashlib.sha256).digest()
        actual_sig = _b64url_decode(sig_seg)
        if not hmac.compare_digest(expected_sig, actual_sig):
            raise ValueError("Invalid JWT signature.")
        payload = json.loads(_b64url_decode(p_seg).decode("utf-8"))
        if int(payload.get("exp", 0)) < int(time.time()):
            raise ValueError("JWT expired.")
        jti = str(payload.get("jti") or "")
        if jti:
            with self._connect() as con:
                rev = con.execute("SELECT 1 FROM revoked_tokens WHERE jti = ?", (jti,)).fetchone()
                if rev is not None:
                    raise ValueError("Token has been revoked.")
        return payload

    def revoke_token(self, token: str) -> None:
        try:
            payload = self.decode_token(token)
        except ValueError:
            return
        jti = str(payload.get("jti") or "")
        if not jti:
            return
        with self._connect() as con:
            con.execute(
                "INSERT OR REPLACE INTO revoked_tokens (jti, revoked_at) VALUES (?, ?)",
                (jti, _utc_now_iso()),
            )

    # --- Registration, Login & Demo Seeding ---

    @staticmethod
    def _normalize_email(email: str) -> str:
        norm = email.strip().lower()
        if not _EMAIL_RE.match(norm):
            raise ValueError("Email không hợp lệ.")
        return norm

    def register(
        self,
        *,
        email: str,
        password: str,
        display_name: str,
        workspace_name: str | None = None,
        workspace_id: str | None = None,
    ) -> tuple[str, UserRecord, WorkspaceRecord, Principal]:
        norm_email = self._normalize_email(email)
        if len(password) < 6:
            raise ValueError("Mật khẩu phải có tối thiểu 6 ký tự.")
        clean_name = display_name.strip() or norm_email.split("@", 1)[0]
        ws_name = (workspace_name or f"Cửa hàng của {clean_name}").strip()
        ws_id = workspace_id or f"ws_{slugify_identifier(ws_name, fallback='shop')[:20]}_{uuid.uuid4().hex[:6]}"
        user_id = f"u_{uuid.uuid4().hex[:10]}"
        now = _utc_now_iso()
        pw_hash = hash_password(password)

        with self._connect() as con:
            existing = con.execute("SELECT 1 FROM users WHERE email = ?", (norm_email,)).fetchone()
            if existing is not None:
                raise ValueError("Email này đã được đăng ký.")
            con.execute(
                "INSERT INTO users (user_id, email, display_name, password_hash, is_active, created_at) VALUES (?, ?, ?, ?, 1, ?)",
                (user_id, norm_email, clean_name, pw_hash, now),
            )
            con.execute(
                "INSERT INTO workspaces (workspace_id, name, created_by, created_at) VALUES (?, ?, ?, ?)",
                (ws_id, ws_name, user_id, now),
            )
            con.execute(
                """
                INSERT INTO workspace_memberships (
                    workspace_id, user_id, role_id, is_owner, allowed_tags_json, row_filters_json,
                    can_approve_workspace_rules, ui_can_view_sql, allow_python_sandbox, created_at, updated_at
                ) VALUES (?, ?, 'owner', 1, ?, '{}', 1, 1, 1, ?, ?)
                """,
                (ws_id, user_id, json.dumps(_ROLE_DEFAULT_TAGS["owner"]), now, now),
            )

        user = UserRecord(user_id=user_id, email=norm_email, display_name=clean_name, created_at=now)
        ws = WorkspaceRecord(workspace_id=ws_id, name=ws_name, created_by=user_id, created_at=now)
        principal = self.build_principal(user_id=user_id, workspace_id=ws_id)
        token = self.issue_token(user_id=user_id, workspace_id=ws_id, email=norm_email)
        return token, user, ws, principal

    def login(
        self,
        *,
        email: str,
        password: str,
        workspace_id: str | None = None,
    ) -> tuple[str, UserRecord, list[WorkspaceRecord], Principal]:
        norm_email = self._normalize_email(email)
        with self._connect() as con:
            row = con.execute("SELECT * FROM users WHERE email = ?", (norm_email,)).fetchone()
            if row is None or not bool(row["is_active"]) or not verify_password(password, row["password_hash"]):
                raise PermissionError("Email hoặc mật khẩu không chính xác.")
            ws_rows = con.execute(
                """
                SELECT w.workspace_id, w.name, w.created_by, w.created_at
                FROM workspace_memberships m
                JOIN workspaces w ON w.workspace_id = m.workspace_id
                WHERE m.user_id = ?
                ORDER BY m.is_owner DESC, w.created_at ASC
                """,
                (row["user_id"],),
            ).fetchall()
        if not ws_rows:
            raise PermissionError("Tài khoản chưa thuộc workspace nào.")
        workspaces = [
            WorkspaceRecord(
                workspace_id=r["workspace_id"],
                name=r["name"],
                created_by=r["created_by"],
                created_at=r["created_at"],
            )
            for r in ws_rows
        ]
        target_ws = workspace_id or workspaces[0].workspace_id
        if target_ws not in {w.workspace_id for w in workspaces}:
            raise PermissionError(f"Tài khoản không có quyền truy cập workspace '{target_ws}'.")
        user = UserRecord(
            user_id=row["user_id"],
            email=row["email"],
            display_name=row["display_name"],
            is_active=bool(row["is_active"]),
            created_at=row["created_at"],
        )
        principal = self.build_principal(user_id=user.user_id, workspace_id=target_ws)
        token = self.issue_token(user_id=user.user_id, workspace_id=target_ws, email=user.email)
        return token, user, workspaces, principal

    def ensure_workspace_exists(self, *, workspace_id: str, name: str, created_by: str = "system") -> None:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                "INSERT OR IGNORE INTO workspaces (workspace_id, name, created_by, created_at) VALUES (?, ?, ?, ?)",
                (workspace_id, name, created_by, now),
            )

    def ensure_seed_account(
        self,
        *,
        workspace_id: str,
        workspace_name: str,
        email: str,
        password: str,
        display_name: str,
        role_id: str,
        is_owner: bool = False,
        allowed_tags: list[str] | None = None,
        row_filters: dict[str, list[str]] | None = None,
        can_approve_workspace_rules: bool = False,
        ui_can_view_sql: bool = False,
        allow_python_sandbox: bool = True,
    ) -> UserRecord:
        norm_email = self._normalize_email(email)
        now = _utc_now_iso()
        self.ensure_workspace_exists(workspace_id=workspace_id, name=workspace_name)
        with self._connect() as con:
            row = con.execute("SELECT * FROM users WHERE email = ?", (norm_email,)).fetchone()
            if row is None:
                user_id = f"u_{slugify_identifier(norm_email.split('@')[0], fallback='user')[:16]}_{uuid.uuid4().hex[:4]}"
                con.execute(
                    "INSERT INTO users (user_id, email, display_name, password_hash, is_active, created_at) VALUES (?, ?, ?, ?, 1, ?)",
                    (user_id, norm_email, display_name, hash_password(password), now),
                )
            else:
                user_id = str(row["user_id"])
            tags = allowed_tags if allowed_tags is not None else _ROLE_DEFAULT_TAGS.get(role_id, ["public_ops"])
            con.execute(
                """
                INSERT OR IGNORE INTO workspace_memberships (
                    workspace_id, user_id, role_id, is_owner, allowed_tags_json, row_filters_json,
                    can_approve_workspace_rules, ui_can_view_sql, allow_python_sandbox, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    workspace_id,
                    user_id,
                    role_id,
                    1 if is_owner else 0,
                    json.dumps(tags, ensure_ascii=False),
                    json.dumps(row_filters or {}, ensure_ascii=False),
                    1 if can_approve_workspace_rules else 0,
                    1 if ui_can_view_sql else 0,
                    1 if allow_python_sandbox else 0,
                    now,
                    now,
                ),
            )
            u_row = con.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)).fetchone()
        return UserRecord(
            user_id=u_row["user_id"],
            email=u_row["email"],
            display_name=u_row["display_name"],
            is_active=bool(u_row["is_active"]),
            created_at=u_row["created_at"],
        )

    # --- Team & Membership Management (Owner Admin UI) ---

    def list_members(self, workspace_id: str) -> list[MemberRecord]:
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT m.*, u.email, u.display_name
                FROM workspace_memberships m
                JOIN users u ON u.user_id = m.user_id
                WHERE m.workspace_id = ?
                ORDER BY m.is_owner DESC, m.created_at ASC
                """,
                (workspace_id,),
            ).fetchall()
        return [self._row_to_member(r) for r in rows]

    def add_member(
        self,
        *,
        workspace_id: str,
        email: str,
        display_name: str,
        password: str | None,
        role_id: str = "operator",
        allowed_tags: list[str] | None = None,
        row_filters: dict[str, list[str]] | None = None,
        ui_can_view_sql: bool = False,
        allow_python_sandbox: bool = True,
    ) -> MemberRecord:
        norm_email = self._normalize_email(email)
        now = _utc_now_iso()
        is_owner = role_id == "owner"
        tags = allowed_tags if allowed_tags is not None else _ROLE_DEFAULT_TAGS.get(role_id, ["public_ops"])
        with self._connect() as con:
            u_row = con.execute("SELECT * FROM users WHERE email = ?", (norm_email,)).fetchone()
            if u_row is None:
                if not password or len(password) < 6:
                    raise ValueError("Mật khẩu khởi tạo cho nhân viên mới phải có tối thiểu 6 ký tự.")
                user_id = f"u_{uuid.uuid4().hex[:10]}"
                con.execute(
                    "INSERT INTO users (user_id, email, display_name, password_hash, is_active, created_at) VALUES (?, ?, ?, ?, 1, ?)",
                    (user_id, norm_email, display_name.strip() or norm_email.split("@")[0], hash_password(password), now),
                )
            else:
                user_id = str(u_row["user_id"])
            con.execute(
                """
                INSERT INTO workspace_memberships (
                    workspace_id, user_id, role_id, is_owner, allowed_tags_json, row_filters_json,
                    can_approve_workspace_rules, ui_can_view_sql, allow_python_sandbox, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(workspace_id, user_id) DO UPDATE SET
                    role_id = excluded.role_id,
                    is_owner = excluded.is_owner,
                    allowed_tags_json = excluded.allowed_tags_json,
                    row_filters_json = excluded.row_filters_json,
                    can_approve_workspace_rules = excluded.can_approve_workspace_rules,
                    ui_can_view_sql = excluded.ui_can_view_sql,
                    allow_python_sandbox = excluded.allow_python_sandbox,
                    updated_at = excluded.updated_at
                """,
                (
                    workspace_id,
                    user_id,
                    role_id,
                    1 if is_owner else 0,
                    json.dumps(tags, ensure_ascii=False),
                    json.dumps(row_filters or {}, ensure_ascii=False),
                    1 if is_owner else 0,
                    1 if (is_owner or ui_can_view_sql) else 0,
                    1 if allow_python_sandbox else 0,
                    now,
                    now,
                ),
            )
            row = con.execute(
                """
                SELECT m.*, u.email, u.display_name
                FROM workspace_memberships m
                JOIN users u ON u.user_id = m.user_id
                WHERE m.workspace_id = ? AND m.user_id = ?
                """,
                (workspace_id, user_id),
            ).fetchone()
        return self._row_to_member(row)

    def update_member(
        self,
        *,
        workspace_id: str,
        user_id: str,
        role_id: str | None = None,
        allowed_tags: list[str] | None = None,
        row_filters: dict[str, list[str]] | None = None,
        ui_can_view_sql: bool | None = None,
        allow_python_sandbox: bool | None = None,
    ) -> MemberRecord:
        now = _utc_now_iso()
        with self._connect() as con:
            cur = con.execute(
                """
                SELECT m.*, u.email, u.display_name
                FROM workspace_memberships m
                JOIN users u ON u.user_id = m.user_id
                WHERE m.workspace_id = ? AND m.user_id = ?
                """,
                (workspace_id, user_id),
            ).fetchone()
            if cur is None:
                raise KeyError(f"Thành viên '{user_id}' không tồn tại trong workspace '{workspace_id}'.")
            new_role = role_id or str(cur["role_id"])
            new_is_owner = new_role == "owner"
            if allowed_tags is not None:
                new_tags = allowed_tags
            elif role_id is not None:
                new_tags = _ROLE_DEFAULT_TAGS.get(new_role, ["public_ops"])
            else:
                new_tags = json.loads(cur["allowed_tags_json"] or "[]")
            new_rls = row_filters if row_filters is not None else json.loads(cur["row_filters_json"] or "{}")
            new_sql = (
                (True if new_is_owner else ui_can_view_sql)
                if ui_can_view_sql is not None
                else (True if new_is_owner else bool(cur["ui_can_view_sql"]))
            )
            new_py = allow_python_sandbox if allow_python_sandbox is not None else bool(cur["allow_python_sandbox"])
            con.execute(
                """
                UPDATE workspace_memberships
                SET role_id = ?, is_owner = ?, allowed_tags_json = ?, row_filters_json = ?,
                    can_approve_workspace_rules = ?, ui_can_view_sql = ?, allow_python_sandbox = ?, updated_at = ?
                WHERE workspace_id = ? AND user_id = ?
                """,
                (
                    new_role,
                    1 if new_is_owner else 0,
                    json.dumps(new_tags, ensure_ascii=False),
                    json.dumps(new_rls, ensure_ascii=False),
                    1 if new_is_owner else 0,
                    1 if new_sql else 0,
                    1 if new_py else 0,
                    now,
                    workspace_id,
                    user_id,
                ),
            )
            row = con.execute(
                """
                SELECT m.*, u.email, u.display_name
                FROM workspace_memberships m
                JOIN users u ON u.user_id = m.user_id
                WHERE m.workspace_id = ? AND m.user_id = ?
                """,
                (workspace_id, user_id),
            ).fetchone()
        return self._row_to_member(row)

    def remove_member(self, *, workspace_id: str, user_id: str) -> bool:
        with self._connect() as con:
            row = con.execute(
                "SELECT is_owner FROM workspace_memberships WHERE workspace_id = ? AND user_id = ?",
                (workspace_id, user_id),
            ).fetchone()
            if row is None:
                return False
            if bool(row["is_owner"]):
                owners = con.execute(
                    "SELECT COUNT(*) AS cnt FROM workspace_memberships WHERE workspace_id = ? AND is_owner = 1",
                    (workspace_id,),
                ).fetchone()
                if int(owners["cnt"]) <= 1:
                    raise ValueError("Không thể xóa chủ cửa hàng duy nhất của workspace.")
            con.execute(
                "DELETE FROM workspace_memberships WHERE workspace_id = ? AND user_id = ?",
                (workspace_id, user_id),
            )
            return True

    def get_user(self, user_id: str) -> UserRecord | None:
        with self._connect() as con:
            row = con.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)).fetchone()
        if row is None:
            return None
        return UserRecord(
            user_id=row["user_id"],
            email=row["email"],
            display_name=row["display_name"],
            is_active=bool(row["is_active"]),
            created_at=row["created_at"],
        )

    def build_principal(
        self,
        *,
        user_id: str,
        workspace_id: str,
        rbac_policy_version: str = "rbac-v0",
    ) -> Principal:
        with self._connect() as con:
            row = con.execute(
                """
                SELECT m.*, u.is_active
                FROM workspace_memberships m
                JOIN users u ON u.user_id = m.user_id
                WHERE m.workspace_id = ? AND m.user_id = ?
                """,
                (workspace_id, user_id),
            ).fetchone()
        if row is None or not bool(row["is_active"]):
            raise PermissionError("Tài khoản không còn quyền truy cập workspace này.")
        return Principal(
            user_id=str(row["user_id"]),
            workspace_id=str(row["workspace_id"]),
            role_id=str(row["role_id"]),
            rbac_policy_version=rbac_policy_version,
            allowed_tags=json.loads(row["allowed_tags_json"] or "[]"),
            is_owner=bool(row["is_owner"]),
            row_filters=json.loads(row["row_filters_json"] or "{}"),
            can_approve_workspace_rules=bool(row["can_approve_workspace_rules"]),
            ui_can_view_sql=bool(row["ui_can_view_sql"]),
            allow_python_sandbox=bool(row["allow_python_sandbox"]),
        )

    @staticmethod
    def _row_to_member(r: sqlite3.Row) -> MemberRecord:
        return MemberRecord(
            workspace_id=str(r["workspace_id"]),
            user_id=str(r["user_id"]),
            email=str(r["email"]),
            display_name=str(r["display_name"]),
            role_id=str(r["role_id"]),
            is_owner=bool(r["is_owner"]),
            allowed_tags=json.loads(r["allowed_tags_json"] or "[]"),
            row_filters=json.loads(r["row_filters_json"] or "{}"),
            can_approve_workspace_rules=bool(r["can_approve_workspace_rules"]),
            ui_can_view_sql=bool(r["ui_can_view_sql"]),
            allow_python_sandbox=bool(r["allow_python_sandbox"]),
            created_at=str(r["created_at"]),
            updated_at=str(r["updated_at"]),
        )


class JWTUserResolver:
    """Resolve authenticated Principal from HS256 Bearer JWT with live RBAC/RLS lookup."""

    def __init__(self, auth_service: AuthService, *, catalog_store: Any | None = None) -> None:
        self.auth_service = auth_service
        self.catalog_store = catalog_store

    def resolve(self, authorization: str | None) -> Principal:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="Thiếu Bearer token xác thực.")
        token = authorization.split(" ", 1)[1].strip()
        try:
            payload = self.auth_service.decode_token(token)
        except ValueError as exc:
            raise HTTPException(status_code=401, detail=f"Token không hợp lệ hoặc đã hết hạn: {exc}") from exc
        user_id = str(payload.get("sub") or "")
        workspace_id = str(payload.get("ws") or "")
        pol_ver = "rbac-v0"
        if self.catalog_store is not None:
            snap = self.catalog_store.get_active_snapshot(workspace_id)
            if snap and isinstance(snap.get("manifest"), dict):
                pol_ver = str(snap["manifest"].get("rbac_policy_version") or pol_ver)
        try:
            return self.auth_service.build_principal(
                user_id=user_id,
                workspace_id=workspace_id,
                rbac_policy_version=pol_ver,
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc


class CompositeUserResolver:
    """Supports both HS256 JWT tokens AND optional static service/demo tokens seamlessly."""

    def __init__(self, resolvers: list[Any]) -> None:
        self._resolvers = list(resolvers)

    def resolve(self, authorization: str | None) -> Principal:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="Missing or malformed Bearer token.")
        last_exc: HTTPException | None = None
        for r in self._resolvers:
            try:
                return r.resolve(authorization)
            except HTTPException as exc:
                last_exc = exc
                if exc.status_code == 403:
                    raise
        raise last_exc or HTTPException(status_code=401, detail="Invalid or expired credentials.")
