"""2.9 Agent Optimization: Tenant-scoped Deterministic Query Cache."""

from __future__ import annotations

import hashlib
import threading

from datamate.core.text import fold_vietnamese
from datamate.core.contracts.response import AgentResponse


class DeterministicQueryCache:
    """Thread-safe, tenant- & snapshot-scoped cache for verified AgentResponses."""

    def __init__(self, max_entries: int = 2048) -> None:
        self._lock = threading.Lock()
        self._max_entries = max_entries
        self._store: dict[str, AgentResponse] = {}

    @staticmethod
    def make_key(
        *,
        workspace_id: str,
        snapshot_id: str,
        question: str,
        as_of_date: str,
        prompt_version: str,
        model_id: str,
        semantic_profile_version: str | None = None,
        role_id: str = "owner",
        rbac_policy_version: str = "rbac-v0",
    ) -> str:
        norm_q = fold_vietnamese(question)
        raw = (
            f"{workspace_id}|{snapshot_id}|{role_id}|{rbac_policy_version}|{norm_q}|{as_of_date}"
            f"|{prompt_version}|{model_id}|{semantic_profile_version or 'no_contract'}"
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]

    def get(self, key: str) -> AgentResponse | None:
        with self._lock:
            resp = self._store.get(key)
            return resp.model_copy(deep=True) if resp is not None else None

    def put(self, key: str, response: AgentResponse) -> None:
        with self._lock:
            if len(self._store) >= self._max_entries:
                # Evict oldest inserted key
                oldest = next(iter(self._store))
                del self._store[oldest]
            self._store[key] = response.model_copy(deep=True)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._store)
