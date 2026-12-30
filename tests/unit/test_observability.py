"""Tests for observability (PII scrubbing, Prometheus metrics) and storage security guards."""

from __future__ import annotations

from pathlib import Path

import pytest

from datamate.infra.observability.logging import _scrub_sensitive_fields
from datamate.infra.observability.metrics import MetricsRegistry
from datamate.infra.storage.object_store import LocalObjectStore


def test_pii_scrubbing_redacts_sensitive_keys():
    ev = {
        "event": "ingest_ready",
        "workspace_id": "biz_101",
        "phone_number": "0901234567",
        "raw_row": ["Chị Lan", "3200000"],
        "api_key": "sk-secret",
        "silver_rows": 1200,
    }
    scrubbed = _scrub_sensitive_fields(None, "info", ev)
    assert scrubbed["workspace_id"] == "biz_101"
    assert scrubbed["silver_rows"] == 1200
    assert scrubbed["phone_number"] == "[REDACTED]"
    assert scrubbed["raw_row"] == "[REDACTED]"
    assert scrubbed["api_key"] == "[REDACTED]"


def test_prometheus_metrics_export():
    m = MetricsRegistry()
    m.inc("datamate_ingest_jobs_total", labels={"status": "ready"})
    m.observe("datamate_ingest_duration_seconds", 0.42, labels={"stage": "total"})
    text = m.render_prometheus()
    assert 'datamate_ingest_jobs_total{status="ready"} 1.0' in text
    assert 'datamate_ingest_duration_seconds_count{stage="total"} 1' in text


def test_local_object_store_blocks_path_traversal(tmp_path: Path):
    store = LocalObjectStore(tmp_path / "obj")
    with pytest.raises(ValueError, match="traversal"):
        store.put_bytes("../../escape.txt", b"boom")
