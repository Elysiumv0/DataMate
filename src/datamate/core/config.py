"""Runtime configuration, secret hygiene (`SecretStr`), and safety guardrails for DataMate."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, SecretStr


class IngestLimits(BaseModel):
    """Hard resource limits protecting the ingest data plane from hostile/malformed files."""

    max_file_size_bytes: int = Field(default=100 * 1024 * 1024, description="100 MB per raw file")
    max_zip_uncompressed_bytes: int = Field(
        default=500 * 1024 * 1024, description="500 MB uncompressed XLSX zip-bomb guard"
    )
    max_sheets_per_workbook: int = Field(default=64)
    max_rows_per_table: int = Field(default=2_000_000)
    max_columns_per_table: int = Field(default=256)
    max_header_scan_rows: int = Field(default=25)
    quarantine_alert_ratio: float = Field(default=0.02, description="Alert if >2% rows quarantined")
    parse_error_alert_ratio: float = Field(default=0.02, description="Alert if >2% cells fail type parse")


class StorageConfig(BaseModel):
    """Object storage backend configuration (LocalFS dev or MinIO/S3 production)."""

    backend: Literal["local", "s3"] = Field(default="local")
    s3_endpoint_url: str | None = Field(default=None)
    s3_bucket: str = Field(default="datamate-lakehouse")
    s3_region: str = Field(default="us-east-1")
    s3_access_key: SecretStr | None = Field(default=None)
    s3_secret_key: SecretStr | None = Field(default=None)


class CatalogConfig(BaseModel):
    """Catalog metadata backend configuration (SQLite dev or PostgreSQL production)."""

    backend: Literal["sqlite", "postgres"] = Field(default="sqlite")
    postgres_dsn: SecretStr | None = Field(default=None)


class ModelConfig(BaseModel):
    """OpenAI-compatible self-hosted model endpoint configuration."""

    base_url: str = Field(default="http://localhost:8000/v1")
    model_name: str = Field(default="qwen/qwen4-35b-a3b", description="Self-hosted Qwen4-35B-A3B")
    api_key: SecretStr = Field(default=SecretStr("local-self-hosted"))
    max_context_tokens: int = Field(default=32768)
    timeout_seconds: float = Field(default=180.0)


class DataMateConfig(BaseModel):
    """Top-level configuration for DataMate storage, DE pipeline, and observability."""

    data_root: Path = Field(default=Path(".datamate"))
    parser_version: str = Field(default="de-v0.2.1")
    limits: IngestLimits = Field(default_factory=IngestLimits)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    catalog: CatalogConfig = Field(default_factory=CatalogConfig)
    model: ModelConfig = Field(default_factory=ModelConfig)
    log_json: bool = Field(default=True)
    log_level: str = Field(default="INFO")

    @property
    def object_store_root(self) -> Path:
        return self.data_root / "object_store"

    @property
    def s3_cache_root(self) -> Path:
        return self.data_root / "s3_cache"

    @property
    def catalog_db_path(self) -> Path:
        return self.data_root / "catalog.sqlite"

    @classmethod
    def from_env(cls) -> "DataMateConfig":
        """Build configuration strictly from environment variables (zero hardcoded secrets)."""
        storage_backend = os.getenv("DATAMATE_STORAGE_BACKEND", "local").strip().lower()
        catalog_backend = os.getenv("DATAMATE_CATALOG_BACKEND", "sqlite").strip().lower()

        s3_ak = os.getenv("DATAMATE_S3_ACCESS_KEY")
        s3_sk = os.getenv("DATAMATE_S3_SECRET_KEY")
        pg_dsn = os.getenv("DATAMATE_POSTGRES_DSN")
        llm_key = os.getenv("DATAMATE_LLM_API_KEY", "local-self-hosted")

        return cls(
            data_root=Path(os.getenv("DATAMATE_DATA_ROOT", ".datamate")),
            storage=StorageConfig(
                backend="s3" if storage_backend == "s3" else "local",
                s3_endpoint_url=os.getenv("DATAMATE_S3_ENDPOINT_URL") or None,
                s3_bucket=os.getenv("DATAMATE_S3_BUCKET", "datamate-lakehouse"),
                s3_region=os.getenv("DATAMATE_S3_REGION", "us-east-1"),
                s3_access_key=SecretStr(s3_ak) if s3_ak else None,
                s3_secret_key=SecretStr(s3_sk) if s3_sk else None,
            ),
            catalog=CatalogConfig(
                backend="postgres" if catalog_backend == "postgres" else "sqlite",
                postgres_dsn=SecretStr(pg_dsn) if pg_dsn else None,
            ),
            model=ModelConfig(
                base_url=os.getenv("DATAMATE_LLM_BASE_URL", "http://localhost:8000/v1"),
                model_name=os.getenv("DATAMATE_LLM_MODEL", "qwen/qwen4-35b-a3b"),
                api_key=SecretStr(llm_key),
            ),
            log_json=os.getenv("DATAMATE_LOG_JSON", "true").lower() in ("1", "true", "yes"),
            log_level=os.getenv("DATAMATE_LOG_LEVEL", "INFO"),
        )
