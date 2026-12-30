"""Storage & catalog factories and exports for DataMate."""

from __future__ import annotations

from datamate.core.config import DataMateConfig
from datamate.infra.storage.catalog_store import CatalogStore, SQLiteCatalogStore
from datamate.infra.storage.object_store import LocalObjectStore, ObjectStore
from datamate.infra.storage.postgres_catalog_store import PostgresCatalogStore
from datamate.infra.storage.s3_object_store import S3ObjectStore


def build_object_store(config: DataMateConfig) -> ObjectStore:
    """Instantiate configured ObjectStore (LocalFS dev or MinIO/S3 production)."""
    if config.storage.backend == "s3":
        return S3ObjectStore(
            bucket=config.storage.s3_bucket,
            endpoint_url=config.storage.s3_endpoint_url,
            access_key=config.storage.s3_access_key.get_secret_value()
            if config.storage.s3_access_key
            else None,
            secret_key=config.storage.s3_secret_key.get_secret_value()
            if config.storage.s3_secret_key
            else None,
            region_name=config.storage.s3_region,
            cache_dir=config.s3_cache_root,
        )
    return LocalObjectStore(config.object_store_root)


def build_catalog_store(config: DataMateConfig) -> CatalogStore:
    """Instantiate configured CatalogStore (SQLite dev or PostgreSQL production)."""
    if config.catalog.backend == "postgres":
        if not config.catalog.postgres_dsn:
            raise ValueError("DATAMATE_POSTGRES_DSN is required when catalog.backend='postgres'")
        return PostgresCatalogStore(config.catalog.postgres_dsn.get_secret_value())
    return SQLiteCatalogStore(config.catalog_db_path)


__all__ = [
    "CatalogStore",
    "LocalObjectStore",
    "ObjectStore",
    "PostgresCatalogStore",
    "S3ObjectStore",
    "SQLiteCatalogStore",
    "build_catalog_store",
    "build_object_store",
]
