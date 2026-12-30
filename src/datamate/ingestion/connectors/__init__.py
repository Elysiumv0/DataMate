"""Pluggable Auto-Sync Data Connectors (Google Sheets, KiotViet, Sapo)."""

from datamate.ingestion.connectors.base import ConnectorConfig, ConnectorPublicView, DataConnector, FetchedDataset
from datamate.ingestion.connectors.google_sheets import GoogleSheetsConnector, parse_google_sheet_url
from datamate.ingestion.connectors.manager import ConnectorManager
from datamate.ingestion.connectors.vietnam_pos import KiotVietConnector, SapoConnector

__all__ = [
    "ConnectorConfig",
    "ConnectorManager",
    "ConnectorPublicView",
    "DataConnector",
    "FetchedDataset",
    "GoogleSheetsConnector",
    "KiotVietConnector",
    "SapoConnector",
    "parse_google_sheet_url",
]
