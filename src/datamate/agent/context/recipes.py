"""Industry-agnostic Procedural Memory retriever (Trusted Assets via trigram + token similarity, zero keyword regex)."""

from __future__ import annotations

from datamate.core.text import fold_vietnamese
from datamate.infra.memory.store import TrustedAsset


def _char_trigrams(text: str) -> set[str]:
    padded = f"  {text}  "
    return {padded[i : i + 3] for i in range(max(0, len(padded) - 2))}


def _similarity_score(query_folded: str, target_folded: str) -> float:
    if not query_folded or not target_folded:
        return 0.0
    q_toks = set(query_folded.split())
    t_toks = set(target_folded.split())
    tok_jaccard = len(q_toks & t_toks) / max(1, len(q_toks | t_toks))
    q_tri = _char_trigrams(query_folded)
    t_tri = _char_trigrams(target_folded)
    tri_jaccard = len(q_tri & t_tri) / max(1, len(q_tri | t_tri))
    return 0.55 * tok_jaccard + 0.45 * tri_jaccard


def retrieve_trusted_assets_context(
    question: str,
    trusted_assets: list[TrustedAsset],
    *,
    top_k: int = 3,
    min_score: float = 0.15,
) -> str:
    """Rank workspace Trusted Assets by general token + char-trigram similarity (works for any industry)."""
    if not trusted_assets:
        return ""
    q_folded = fold_vietnamese(question)
    scored: list[tuple[float, TrustedAsset]] = []
    for ta in trusted_assets:
        score = _similarity_score(q_folded, fold_vietnamese(ta.question_pattern))
        if score >= min_score:
            scored.append((score, ta))
    scored.sort(key=lambda x: -x[0])
    chosen = [ta for _, ta in scored[:top_k]]
    if not chosen:
        return ""

    lines = ["### WORKSPACE TRUSTED QUERIES (VERIFIED EXAMPLES)"]
    for ta in chosen:
        lines.append(f"- Pattern: {ta.question_pattern}\n  Verified SQL: `{ta.verified_sql}`")
    return "\n".join(lines)
