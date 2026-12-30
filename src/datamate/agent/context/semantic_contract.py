"""Render trusted workspace semantics separately from unresolved onboarding questions."""

from __future__ import annotations

from datamate.infra.memory.store import WorkspaceProfile


def render_workspace_semantic_contract(
    profile: WorkspaceProfile | None,
    *,
    include_open_questions: bool = True,
) -> str:
    """Only approved rules become trusted context; open questions remain explicitly unresolved."""
    if profile is None:
        return ""

    lines: list[str] = []
    if profile.status == "approved":
        lines.extend(
            [
                "### USER-APPROVED WORKSPACE SEMANTIC CONTRACT",
                f"Contract version: {profile.profile_version} | schema_hash: {profile.schema_hash}",
            ]
        )
        lines.extend(f"- {rule}" for rule in profile.business_rules)
        lines.extend(
            [
                f"- Default ranking metric: {profile.default_ranking_metric}",
                f"- Exclude cancelled orders: {profile.exclude_cancelled_orders}",
                f"- Exclude returned orders: {profile.exclude_returned_orders}",
                f"- Workspace timezone: {profile.timezone}",
            ]
        )

    if include_open_questions and profile.open_questions:
        if lines:
            lines.append("")
        lines.append("### OPEN SEMANTIC QUESTIONS (UNRESOLVED — NOT RULES)")
        for item in profile.open_questions:
            options = " | ".join(item.options) if item.options else "free-form answer"
            topics = ", ".join(item.topics) if item.topics else "general"
            lines.append(
                f"- [{item.question_id}] ({topics}) {item.question} Options: {options}"
            )

    return "\n".join(lines)
