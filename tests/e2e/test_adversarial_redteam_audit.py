"""Permanent pytest regression gate wrapping the 19-check Adversarial & Multi-Turn Red-Team Audit."""

from __future__ import annotations

from evals.adversarial.suite import LIVE_ADVERSARIAL_SCENARIOS, run_offline_redteam_audit


def test_adversarial_redteam_19_invariants_all_pass() -> None:
    report = run_offline_redteam_audit()
    failed = [c for c in report["checks"] if c["status"] != "PASS"]
    assert not failed, f"Adversarial audit failures: {failed}"
    assert report["passed"] == 19
    assert len(LIVE_ADVERSARIAL_SCENARIOS) >= 27
