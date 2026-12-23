"""Core store, state machine, lease, idempotency and artifact-binding tests."""
from __future__ import annotations

import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from tests.support import make_config  # noqa: F401  (sets sys.path)
from apr.artifacts import ArtifactStore
from apr.errors import (
    ArtifactConflict,
    IdempotencyConflict,
    LeaseExpired,
    LeaseMismatch,
    NotFoundError,
    ValidationError,
)
from apr.model import GateRequirement, QualityPolicy, Usage
from apr.store import Store
from apr.util import Clock, sha256_text


class FakeClock:
    def __init__(self, start: int = 1_800_000_000_000):
        self.t = start
        self.lock = threading.Lock()

    def now(self) -> int:
        with self.lock:
            return self.t

    def advance(self, ms: int) -> None:
        with self.lock:
            self.t += ms


def proposal(key: str, **overrides):
    p = {
        "dedup_key": key,
        "task_type": "unit_task",
        "role": "worker",
        "backend": "mock",
        "input": {"key": key},
        "max_attempts": 3,
    }
    p.update(overrides)
    return p


class StoreCoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = FakeClock()
        self.store = Store(Path(self.tmp.name) / "apr.sqlite", clock=Clock(self.clock.now), busy_timeout_ms=50, busy_retry_ms=300)

    def tearDown(self):
        self.tmp.cleanup()

    def submit(self, *proposals, wip=None, max_pending=None):
        return self.store.apply_plan("wf", "v1", list(proposals), role_wip_limits=wip, max_pending=max_pending)

    def claim(self, worker="w1", **kwargs):
        defaults = {"max_running": 4, "lease_ms": 1000, "now_ms": self.clock.now()}
        defaults.update(kwargs)
        return self.store.claim_next(worker, **defaults)

    def complete(self, claim, *, artifacts=None, reviews=None, result=None, usage=None):
        arts = artifacts or []
        return self.store.complete_attempt(
            claim["attempt_id"], claim["lease_token"],
            result=result if result is not None else {"ok": True},
            artifacts=arts,
            reviews=reviews or [],
            usage=usage if usage is not None else Usage.unavailable(),
            blob_sizes={a["digest"]: int(a.get("size_bytes", 1)) for a in arts},
            now_ms=self.clock.now(),
        )

    def artifact(self, logical_key="art:1", digest=None, base=None, kind="document"):
        return {
            "logical_key": logical_key,
            "kind": kind,
            "schema_version": "v1",
            "media_type": "application/json",
            "base_version_id": base,
            "metadata": {},
            "digest": digest or sha256_text(logical_key + ":content"),
            "size_bytes": 10,
        }

    # ------------------------------------------------------------------ state / DAG
    def test_dag_claim_and_illegal_state_transition(self):
        res = self.submit(
            proposal("a"),
            proposal("b", depends_on=["a"]),
            proposal("c", depends_on=["b"]),
        )
        self.assertEqual(len(res["created"]), 3)
        c1, why = self.claim()
        self.assertEqual(c1["task"]["dedup_key"], "a")
        # b/c are blocked until their dependencies succeed.
        c_again, why2 = self.claim()
        self.assertIsNone(c_again)
        self.assertEqual(why2, "queue:empty")
        # Illegal direct pending -> succeeded transition is rejected by trigger.
        b_row = self.store.get_task_by_key("wf", "b")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._write(lambda conn: conn.execute("UPDATE tasks SET status='succeeded' WHERE id=?", (b_row["id"],)))
        self.complete(c1)
        c2, _ = self.claim()
        self.assertEqual(c2["task"]["dedup_key"], "b")
        self.complete(c2)
        c3, _ = self.claim()
        self.assertEqual(c3["task"]["dedup_key"], "c")
        self.complete(c3)
        self.assertEqual(self.store.task_plan_counts()["by_status"], {"succeeded": 3})

    def test_plan_idempotency_conflict_cycle_and_missing_dependency(self):
        first = self.submit(proposal("a"), proposal("b", depends_on=["a"]))
        again = self.submit(proposal("a"), proposal("b", depends_on=["a"]))
        self.assertEqual(first["created"], ["a", "b"])
        self.assertEqual(again["created"], [])
        self.assertEqual(set(again["existing"]), {"a", "b"})
        self.assertEqual(len(self.store.list_tasks(workflow_id="wf")), 2)
        with self.assertRaises(IdempotencyConflict):
            self.submit(proposal("a", input={"key": "changed"}))
        with self.assertRaises(ValidationError) as ctx:
            self.submit(proposal("x", depends_on=["y"]), proposal("y", depends_on=["x"]))
        self.assertEqual(ctx.exception.code, "DEPENDENCY_CYCLE")
        with self.assertRaises(NotFoundError) as ctx2:
            self.submit(proposal("z", depends_on=["missing"]))
        self.assertEqual(ctx2.exception.code, "DEPENDENCY_NOT_FOUND")
        self.assertEqual(len(self.store.list_tasks(workflow_id="wf")), 2)

    # ------------------------------------------------------------------ leases
    def test_expired_lease_fencing_and_stale_worker_rejection(self):
        self.submit(proposal("a"))
        c1, _ = self.claim(lease_ms=500)
        token1 = c1["lease_token"]
        self.clock.advance(501)
        self.assertFalse(self.store.heartbeat(c1["attempt_id"], token1, 500, now_ms=self.clock.now()))
        with self.assertRaises(LeaseExpired):
            self.complete(c1)
        # Recovery marks the expired attempt abandoned and requeues the task.
        expired = self.store.recover_expired(self.clock.now())
        self.assertEqual(len(expired), 1)
        self.assertEqual(expired[0]["id"], c1["attempt_id"])
        t = self.store.get_task(c1["task"]["id"])
        self.assertEqual(t["status"], "pending")
        self.assertEqual(t["attempts"], 1)
        c2, _ = self.claim(lease_ms=500)
        self.assertEqual(c2["attempt_no"], 2)
        self.assertNotEqual(c2["lease_token"], token1)
        # Both fencing dimensions reject the stale worker: token and attempt id.
        with self.assertRaises(LeaseMismatch):
            self.store.complete_attempt(c1["attempt_id"], token1, result={}, artifacts=[], reviews=[], usage=Usage.unavailable())
        with self.assertRaises(LeaseMismatch):
            self.store.complete_attempt(c2["attempt_id"], token1, result={}, artifacts=[], reviews=[], usage=Usage.unavailable())
        self.assertFalse(self.store.heartbeat(c1["attempt_id"], token1, 500, now_ms=self.clock.now()))
        self.assertTrue(self.store.heartbeat(c2["attempt_id"], c2["lease_token"], 500, now_ms=self.clock.now()))
        self.complete(c2)
        self.assertEqual(self.store.get_task(c1["task"]["id"])["status"], "succeeded")
        attempts = self.store._read(lambda conn: [dict(r) for r in conn.execute("SELECT attempt_no,status FROM task_attempts ORDER BY attempt_no")])
        self.assertEqual([(a["attempt_no"], a["status"]) for a in attempts], [(1, "abandoned"), (2, "succeeded")])

    def test_expired_lease_exhaustion(self):
        self.submit(proposal("a", max_attempts=1))
        c1, _ = self.claim(lease_ms=200)
        self.clock.advance(250)
        self.store.recover_expired(self.clock.now())
        t = self.store.get_task(c1["task"]["id"])
        self.assertEqual(t["status"], "failed")
        self.assertEqual(t["error_code"], "LEASE_EXPIRED")
        self.assertEqual(self.store.list_usage()[0]["source"], "unavailable")

    # ------------------------------------------------------------------ ingestion / reviews / submissions
    def test_idempotent_ingestion_and_review_binding(self):
        self.submit(proposal("produce", role="writer"))
        c1, _ = self.claim()
        a1 = self.artifact()
        first = self.complete(c1, artifacts=[a1], usage=Usage.reported(input_tokens=10, output_tokens=5, model_calls=1, agent_starts=1))
        self.assertFalse(first["idempotent"])
        v1 = first["artifacts"][0]["id"]
        dup = self.complete(c1, artifacts=[a1], usage=Usage.reported(input_tokens=10, output_tokens=5, model_calls=1, agent_starts=1))
        self.assertTrue(dup["idempotent"])
        self.assertEqual(len(self.store.list_versions("art:1")), 1)
        self.assertEqual(len(self.store.list_usage()), 1)
        # Prepare an audit task bound to exactly v1.
        self.submit(proposal("audit-v1", role="reviewer", input_artifacts=[{"name": "draft", "version_id": v1, "digest": a1["digest"]}]))
        c2, _ = self.claim()
        self.assertEqual(c2["task"]["dedup_key"], "audit-v1")
        version = self.store.get_artifact_version(v1)
        good_review = {"gate": "independent_review", "artifact_version_id": v1, "artifact_digest": version["digest"], "verdict": "pass", "criteria_version": "c1", "findings": []}
        # Wrong digest is rejected inside the audit task transaction.
        wrong = dict(good_review, artifact_digest="0" * 64)
        with self.assertRaises(ValidationError) as ctx2:
            self.complete(c2, reviews=[wrong])
        self.assertEqual(ctx2.exception.code, "REVIEW_DIGEST_MISMATCH")
        # Correct review commits atomically with task success.
        audit = self.complete(c2, reviews=[good_review])
        self.assertEqual(audit["reviews"][0]["gate"], "independent_review")
        # A review cannot target a version that is not an input of the reviewing task.
        self.submit(proposal("self-audit", role="writer", input_artifacts=[]))
        c3, _ = self.claim()
        with self.assertRaises(ValidationError) as ctx3:
            self.complete(c3, artifacts=[self.artifact("art:other")], reviews=[dict(good_review, artifact_version_id=v1, artifact_digest=version["digest"])])
        self.assertEqual(ctx3.exception.code, "REVIEW_TARGET_NOT_INPUT")

    def test_quality_policy_version_binding_and_submission(self):
        policy = QualityPolicy("p", "v1", (GateRequirement("independent_review", "c1", "pass", True),))
        self.submit(proposal("produce", role="writer"))
        c1, _ = self.claim()
        a1 = self.artifact()
        v1 = self.complete(c1, artifacts=[a1])["artifacts"][0]["id"]
        with self.assertRaises(ValidationError) as ctx:
            self.store.try_submit(submission_key="s1", logical_key="art:1", artifact_version_id=v1, policy=policy)
        self.assertEqual(ctx.exception.code, "QUALITY_GATE_FAILED")
        # Reviewer same role as producer is rejected by independent-role gate.
        self.submit(proposal("audit-same-role", role="writer", input_artifacts=[{"name": "draft", "version_id": v1}]))
        c_same, _ = self.claim()
        ver = self.store.get_artifact_version(v1)
        rv = {"gate": "independent_review", "artifact_version_id": v1, "artifact_digest": ver["digest"], "verdict": "pass", "criteria_version": "c1", "findings": []}
        self.complete(c_same, reviews=[rv])
        with self.assertRaises(ValidationError):
            self.store.try_submit(submission_key="s1", logical_key="art:1", artifact_version_id=v1, policy=policy)
        # Independent reviewer produces a pass for v1.
        self.submit(proposal("audit-independent", role="reviewer", input_artifacts=[{"name": "draft", "version_id": v1}]))
        c_rev, _ = self.claim()
        self.complete(c_rev, reviews=[rv])
        sub = self.store.try_submit(submission_key="s1", logical_key="art:1", artifact_version_id=v1, policy=policy)
        self.assertFalse(sub["idempotent"])
        self.assertEqual(sub["artifact_digest"], ver["digest"])
        # Repeating the same submission is idempotent and creates no duplicate.
        dup = self.store.try_submit(submission_key="s1", logical_key="art:1", artifact_version_id=v1, policy=policy)
        self.assertTrue(dup["idempotent"])
        self.assertEqual(len(self.store.list_submissions()), 1)
        # New version v2 requires a new review for its own digest; old v1 pass does not carry over.
        self.submit(proposal("revise", role="writer", input_artifacts=[{"name": "base", "version_id": v1}]))
        c_new, _ = self.claim()
        a2 = self.artifact("art:1", digest=sha256_text("second content"), base=v1)
        v2 = self.complete(c_new, artifacts=[a2], result={"revised": True})["artifacts"][0]["id"]
        self.assertEqual(self.store.get_head("art:1")["artifact_version_id"], v2)
        with self.assertRaises(ArtifactConflict):
            self.store.try_submit(submission_key="s2", logical_key="art:1", artifact_version_id=v1, policy=policy)
        with self.assertRaises(ValidationError):
            self.store.try_submit(submission_key="s2", logical_key="art:1", artifact_version_id=v2, policy=policy)
        # Reviews are immutable and updates/deletes are blocked by triggers.
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._write(lambda conn: conn.execute("UPDATE reviews SET verdict='fail'"))
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._write(lambda conn: conn.execute("DELETE FROM artifact_versions"))

    # ------------------------------------------------------------------ conflicts / CAS
    def test_optimistic_base_conflict_serializes_concurrent_writers(self):
        self.submit(proposal("base", role="writer"), proposal("writer-b", role="writer"), proposal("writer-c", role="writer"))
        c0, _ = self.claim()
        v1 = self.complete(c0, artifacts=[self.artifact("art:1")])["artifacts"][0]["id"]
        cb, _ = self.claim()
        cc, _ = self.claim()
        res_b = self.complete(cb, artifacts=[self.artifact("art:1", digest=sha256_text("b"), base=v1)])
        v2 = res_b["artifacts"][0]["id"]
        with self.assertRaises(ArtifactConflict):
            self.complete(cc, artifacts=[self.artifact("art:1", digest=sha256_text("c"), base=v1)])
        self.assertEqual(len(self.store.list_versions("art:1")), 2)
        self.assertEqual(self.store.get_head("art:1")["artifact_version_id"], v2)
        loser = self.store.get_task(cc["task"]["id"])
        self.assertEqual(loser["status"], "running")

    def test_cas_path_escape_deduplication_and_tamper_detection(self):
        tmp = Path(self.tmp.name)
        art = ArtifactStore(tmp / "rt", max_artifact_bytes=1024)
        ws = art.create_workspace("a_1")
        (tmp / "outside.txt").write_text("secret", encoding="utf-8")
        with self.assertRaises(ValidationError) as ctx:
            art.ingest_file(ws, "../outside.txt")
        self.assertEqual(ctx.exception.code, "INVALID_ARTIFACT_PATH")
        abs_path = str((tmp / "outside.txt").resolve())
        with self.assertRaises(ValidationError):
            art.ingest_file(ws, abs_path)
        (ws / "empty.txt").write_text("", encoding="utf-8")
        with self.assertRaises(ValidationError) as ctx2:
            art.ingest_file(ws, "empty.txt")
        self.assertEqual(ctx2.exception.code, "EMPTY_ARTIFACT")
        (ws / "artifacts").mkdir(exist_ok=True)
        (ws / "artifacts/a.json").write_text('{"x":1}', encoding="utf-8")
        (ws / "artifacts/b.json").write_text('{"x":1}', encoding="utf-8")
        d1, s1 = art.ingest_file(ws, "artifacts/a.json")
        d2, s2 = art.ingest_file(ws, "artifacts/b.json")
        self.assertEqual(d1, d2)
        self.assertEqual(s1, s2)
        with self.assertRaises(ValidationError):
            art.ingest_file(ws, "artifacts/a.json", declared_sha256="f" * 64)
        st = Store(tmp / "rt" / "check.sqlite")
        c = st.apply_plan("wf", "v1", [proposal("x")])["tasks"]["x"]
        cl, _ = st.claim_next("w", max_running=1, lease_ms=10000)
        st.complete_attempt(cl["attempt_id"], cl["lease_token"], result={}, artifacts=[{"logical_key": "art:1", "kind": "document", "schema_version": "v1", "media_type": "application/json", "base_version_id": None, "metadata": {}, "digest": d1, "size_bytes": s1}], reviews=[], usage=Usage.unavailable(), blob_sizes={d1: s1})
        self.assertTrue(art.verify_blobs(st)["ok"])
        # Tamper with the read-only CAS blob and confirm integrity detection.
        dest = art.path_for(d1)
        import os
        os.chmod(dest, 0o644)
        dest.write_text("tampered", encoding="utf-8")
        check = art.verify_blobs(st)
        self.assertFalse(check["ok"])
        self.assertIn(d1, check["corrupt"])

    # ------------------------------------------------------------------ budgets
    def test_budget_limits_and_unobservable_usage_fail_closed(self):
        self.store.set_budget("tok", {"max_total_tokens": 100})
        self.submit(proposal("t1", budget_key="tok", estimated_tokens=60))
        c1, _ = self.claim()
        self.assertIsNotNone(c1)
        self.complete(c1, usage=Usage.reported(input_tokens=50, output_tokens=20, model_calls=1, agent_starts=1))
        self.submit(proposal("t2", budget_key="tok", estimated_tokens=40), proposal("t3", budget_key="tok", estimated_tokens=30))
        c3, _ = self.claim(max_running=1)
        self.assertEqual(c3["task"]["dedup_key"], "t3")
        c2, blocked = self.claim(max_running=2)
        self.assertIsNone(c2)
        self.assertEqual(blocked, "budget:total_tokens")
        # Unobservable usage fails closed for token-limited budgets.
        self.store.set_budget("unobs", {"max_total_tokens": 100})
        self.submit(
            proposal("u1", budget_key="unobs", backend="dsh_headless", priority=60),
            proposal("u2", budget_key="unobs", backend="dsh_headless", priority=50),
        )
        cu, _ = self.claim(max_running=2)
        self.assertEqual(cu["task"]["dedup_key"], "u1")
        self.complete(cu, usage=Usage.unavailable())
        cu2, blocked2 = self.claim(max_running=2)
        self.assertIsNone(cu2)
        self.assertEqual(blocked2, "budget:usage_unobservable")


if __name__ == "__main__":
    unittest.main()
