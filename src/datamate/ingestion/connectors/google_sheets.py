"""Google Sheets Live Sync Connector (multi-sheet XLSX or single-tab CSV export -> Medallion IngestPipeline)."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx

from datamate.core.text import slugify_identifier
from datamate.ingestion.connectors.base import FetchedDataset

_SHEET_ID_RE = re.compile(r"/spreadsheets/d/([A-Za-z0-9_-]{15,})")
_BARE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{20,}$")
_GID_RE = re.compile(r"(?:^|[#&?])gid=(\d+)")


def parse_google_sheet_url(raw_url: str) -> tuple[str, str | None]:
    """Extract (spreadsheet_id, optional gid) from any standard Google Sheets link or bare ID."""
    text = (raw_url or "").strip()
    if not text:
        raise ValueError("Thiếu đường dẫn Google Sheets (sheet_url).")
    m = _SHEET_ID_RE.search(text)
    if m:
        sheet_id = m.group(1)
        parsed = urlparse(text)
        gid = None
        qs = parse_qs(parsed.query)
        if qs.get("gid"):
            gid = qs["gid"][0]
        else:
            mg = _GID_RE.search(parsed.fragment or "")
            if mg:
                gid = mg.group(1)
        return sheet_id, gid
    if _BARE_ID_RE.match(text):
        return text, None
    raise ValueError(
        "Đường dẫn không đúng định dạng Google Sheets (cần dạng https://docs.google.com/spreadsheets/d/<ID>/...)."
    )


class GoogleSheetsConnector:
    """Live Google Sheets exporter supporting multi-sheet XLSX or single-sheet CSV + optional Bearer token."""

    kind = "google_sheets"

    def __init__(
        self,
        *,
        timeout_seconds: float = 30.0,
        max_download_bytes: int = 50 * 1024 * 1024,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.max_download_bytes = max_download_bytes
        self._transport = transport

    def validate_config(self, config: dict[str, Any]) -> dict[str, Any]:
        sheet_url = str(config.get("sheet_url") or "").strip()
        sheet_id, parsed_gid = parse_google_sheet_url(sheet_url)
        fmt = str(config.get("export_format") or "xlsx").strip().lower()
        if fmt not in ("xlsx", "csv"):
            raise ValueError("export_format chỉ hỗ trợ 'xlsx' (tất cả sheet) hoặc 'csv' (1 tab).")
        gid = str(config.get("gid") or parsed_gid or "").strip() or None
        table_prefix = slugify_identifier(str(config.get("table_prefix") or "google_sheet"), fallback="google_sheet")
        out: dict[str, Any] = {
            "sheet_url": sheet_url,
            "spreadsheet_id": sheet_id,
            "export_format": fmt,
            "table_prefix": table_prefix,
        }
        if gid:
            out["gid"] = gid
        if config.get("bearer_token"):
            out["bearer_token"] = str(config["bearer_token"]).strip()
        return out

    def fetch(self, config: dict[str, Any]) -> FetchedDataset:
        clean = self.validate_config(config)
        sheet_id = clean["spreadsheet_id"]
        fmt = clean["export_format"]
        gid = clean.get("gid")
        prefix = clean["table_prefix"]

        if fmt == "csv":
            url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv"
            if gid:
                url += f"&gid={gid}"
            filename = f"{prefix}.csv"
        else:
            url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=xlsx"
            filename = f"{prefix}.xlsx"

        headers: dict[str, str] = {"User-Agent": "DataMate-Connector/1.0"}
        if clean.get("bearer_token"):
            headers["Authorization"] = f"Bearer {clean['bearer_token']}"

        client_kwargs: dict[str, Any] = {"timeout": self.timeout_seconds, "follow_redirects": True}
        if self._transport is not None:
            client_kwargs["transport"] = self._transport

        with httpx.Client(**client_kwargs) as client:
            resp = client.get(url, headers=headers)

        if resp.status_code in (401, 403):
            raise PermissionError(
                "Không thể tải Google Sheet (HTTP 401/403). Hãy chia sẻ sheet ở chế độ "
                "'Bất kỳ ai có đường liên kết đều có thể xem' hoặc cấu hình OAuth Bearer token."
            )
        if resp.status_code != 200:
            raise RuntimeError(f"Google Sheets export thất bại với HTTP {resp.status_code}.")

        content = resp.content
        if len(content) > self.max_download_bytes:
            raise ValueError(f"File Google Sheets ({len(content)} bytes) vượt giới hạn {self.max_download_bytes} bytes.")

        ctype = (resp.headers.get("content-type") or "").lower()
        head_sample = content[:512].lstrip().lower()
        if "text/html" in ctype or head_sample.startswith(b"<!doctype html") or head_sample.startswith(b"<html"):
            raise PermissionError(
                "Google trả về trang đăng nhập HTML thay vì dữ liệu bảng tính. "
                "Hãy bật quyền xem cho đường liên kết hoặc cung cấp OAuth Bearer token."
            )
        if fmt == "xlsx" and not content[:2] == b"PK":
            raise ValueError("Dữ liệu tải về không phải file XLSX hợp lệ.")

        return FetchedDataset(
            files=[(filename, content)],
            source_summary=f"Google Sheets ({sheet_id[:10]}..., {fmt}, {len(content):,} bytes)",
        )
