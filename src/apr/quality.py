"""Quality gate evaluation bound to exact artifact versions and immutable digests."""
from __future__ import annotations

import sqlite3
from typing import Any

from .model import QualityPolicy


def check_policy_conn(conn: sqlite3.Connection, version: sqlite3.Row | dict[str, Any], policy: QualityPolicy) -> list[str]:
    """Return all reasons why this exact artifact version fails the policy.

    Each gate evaluates the latest review for that gate on this artifact version.
    A newer failing/revising verdict overrides an older pass. Criteria version
    mismatches invalidate older conclusions. Independent-role and distinct-task
    checks prevent the producer from approving its own version.
    """
    reasons: list[str] = []
    if not policy.gates:
        return ["policy has no gates"]
    version_id = str(version["id"])
    producer_role = str(version["producer_role"])
    producer_task_id = str(version["task_id"])
    for gate in policy.gates:
        if not gate.name or not gate.criteria_version:
            reasons.append("policy contains an empty gate definition")
            continue
        row = conn.execute(
            "SELECT * FROM reviews WHERE artifact_version_id=? AND gate=? ORDER BY seq DESC LIMIT 1",
            (version_id, gate.name),
        ).fetchone()
        if row is None:
            reasons.append(f"missing review: {gate.name}")
            continue
        if row["artifact_digest"] != version["digest"]:
            reasons.append(f"digest mismatch on review: {gate.name}")
            continue
        if row["criteria_version"] != gate.criteria_version:
            reasons.append(f"criteria version mismatch: {gate.name} needs {gate.criteria_version}, latest is {row['criteria_version']}")
            continue
        if row["verdict"] != gate.required_verdict:
            reasons.append(f"gate {gate.name} latest verdict is {row['verdict']}, requires {gate.required_verdict}")
            continue
        if gate.require_independent_role:
            if row["reviewer_role"] == producer_role:
                reasons.append(f"gate {gate.name} reviewer role {row['reviewer_role']} is not independent from producer {producer_role}")
            if row["reviewer_task_id"] == producer_task_id:
                reasons.append(f"gate {gate.name} reviewer task equals producer task")
    return reasons


def check_policy(store, version_id: str, policy: QualityPolicy) -> dict[str, Any]:
    """Read-only helper for diagnostics/reporting."""
    version = store.get_artifact_version(version_id)
    if version is None:
        return {"ok": False, "reasons": ["artifact version not found"]}
    reasons: list[str] = []

    def run(conn):
        reasons.extend(check_policy_conn(conn, conn.execute("SELECT * FROM artifact_versions WHERE id=?", (version_id,)).fetchone(), policy))

    store._read(run)
    return {"ok": not reasons, "reasons": reasons}
