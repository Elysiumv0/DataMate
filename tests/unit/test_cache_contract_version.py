"""Cache invalidation when workspace semantics change."""

from datamate.infra.memory.cache import DeterministicQueryCache


def test_cache_key_changes_with_semantic_contract_version():
    common = {
        "workspace_id": "ws_1",
        "snapshot_id": "snap_1",
        "question": "hàng nào bán chạy nhất",
        "as_of_date": "2026-12-16",
        "prompt_version": "agent-v0.8",
        "model_id": "qwen/qwen4-35b-a3b",
    }

    v1 = DeterministicQueryCache.make_key(**common, semantic_profile_version="wp-v1")
    v2 = DeterministicQueryCache.make_key(**common, semantic_profile_version="wp-v2")

    assert v1 != v2
