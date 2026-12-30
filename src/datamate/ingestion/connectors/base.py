"""Pluggable DataConnector protocol, secret-masked config contracts, and fetched dataset payload."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field

ConnectorKind = Literal["google_sheets", "kiotviet", "sapo"]
_SECRET_KEYS = frozenset({"api_key", "access_token", "client_secret", "bearer_token", "password", "secret"})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def mask_connector_config(cfg: dict[str, Any]) -> dict[str, Any]:
    """Strip/mask secret credential fields before ever returning connector config to UI/logs."""
    masked: dict[str, Any] = {}
    for k, v in cfg.items():
        if k.lower() in _SECRET_KEYS and v:
            s = str(v)
            masked[k] = f"••••{s[-4:]}" if len(s) >= 6 else "••••••"
        else:
            masked[k] = v
    return masked


class ConnectorConfig(BaseModel):
    connector_id: str
    workspace_id: str
    name: str
    kind: ConnectorKind
    config: dict[str, Any] = Field(default_factory=dict)
    sync_interval_minutes: int = Field(default=0, ge=0, le=10080, description="0 = manual only; >0 = auto-sync interval")
    ingest_mode: str = Field(default="full_replace")
    enabled: bool = True
    last_sync_at: str | None = None
    last_sync_status: str | None = None
    last_sync_job_id: str | None = None
    last_sync_error: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)

    def to_public_view(self) -> "ConnectorPublicView":
        return ConnectorPublicView(
            connector_id=self.connector_id,
            workspace_id=self.workspace_id,
            name=self.name,
            kind=self.kind,
            config=mask_connector_config(self.config),
            sync_interval_minutes=self.sync_interval_minutes,
            ingest_mode=self.ingest_mode,
            enabled=self.enabled,
            last_sync_at=self.last_sync_at,
            last_sync_status=self.last_sync_status,
            last_sync_job_id=self.last_sync_job_id,
            last_sync_error=self.last_sync_error,
            created_at=self.created_at,
            updated_at=self.updated_at,
        )


class ConnectorPublicView(BaseModel):
    connector_id: str
    workspace_id: str
    name: str
    kind: ConnectorKind
    config: dict[str, Any] = Field(default_factory=dict)
    sync_interval_minutes: int = 0
    ingest_mode: str = "full_replace"
    enabled: bool = True
    last_sync_at: str | None = None
    last_sync_status: str | None = None
    last_sync_job_id: str | None = None
    last_sync_error: str | None = None
    created_at: str = ""
    updated_at: str = ""


@dataclass
class FetchedDataset:
    """Normalized file payloads returned by a connector ready to enter AsyncIngestQueue -> IngestPipeline."""

    files: list[tuple[str, bytes]] = field(default_factory=list)
    source_summary: str = ""


@runtime_checkable
class DataConnector(Protocol):
    kind: ConnectorKind

    def validate_config(self, config: dict[str, Any]) -> dict[str, Any]: ...

    def fetch(self, config: dict[str, Any]) -> FetchedDataset: ...
