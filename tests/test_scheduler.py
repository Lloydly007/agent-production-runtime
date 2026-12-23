"""Scheduler policy tests: aging, role caps, WIP backpressure and supply guards."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from tests.support import make_config  # noqa: F401
from apr.model import Usage
from apr.store import Store
from apr.util import Clock
from tests.test_core_store import FakeClock


def task(key: str, role: str = "worker", priority: float = 50, depends_on=None, input_artifacts=None, **extra):
    p = {
        "dedup_key": key,
        "task_type": "unit_task",
        "role": role,
        "backend": "mock",
        "priority": priority,
        "input": {"key": key},
        "depends_on": depends_on or [],
        "input_artifacts": input_artifacts or [],
    }
    p.update(extra)
    return p


class SchedulerPolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = FakeClock()
        self.store = Store(Path(self.tmp.name) / "apr.sqlite", clock=Clock(self.clock.now), busy_timeout_ms=50, busy_retry_ms=300)

    def tearDown(self):
        self.tmp.cleanup()

    def plan(self, *props, **kwargs):
        return self.store.apply_plan("wf", "v1", list(props), **kwargs)

    def claim(self, **kwargs):
        opts = {"max_running": 4, "lease_ms": 10_000, "now_ms": self.clock.now()}
        opts.update(kwargs)
        return self.store.claim_next("w", **opts)

    def finish(self, claim):
        return self.store.complete_attempt(claim["attempt_id"], claim["lease_token"], result={}, artifacts=[], reviews=[], usage=Usage.unavailable(), now_ms=self.clock.now())

    def test_priority_aging_prevents_starvation(self):
        self.plan(task("low", priority=10), task("high1", priority=100))
        c1, _ = self.claim(max_running=1, aging_per_second=50.0, aging_cap=200.0)
        self.assertEqual(c1["task"]["dedup_key"], "high1")
        self.finish(c1)
        self.clock.advance(3000)
        self.plan(task("high2", priority=100))
        c2, _ = self.claim(max_running=1, aging_per_second=50.0, aging_cap=200.0)
        # low has aged to 10 + min(200, 3*50) = 160, exceeding high2's 100.
        self.assertEqual(c2["task"]["dedup_key"], "low")
        self.finish(c2)
        c3, _ = self.claim(max_running=1, aging_per_second=50.0, aging_cap=200.0)
        self.assertEqual(c3["task"]["dedup_key"], "high2")

    def test_role_caps_share_capacity_and_respect_limits(self):
        self.plan(
            task("g1", role="generator", priority=60),
            task("g2", role="generator", priority=60),
            task("g3", role="generator", priority=60),
            task("r1", role="reviewer", priority=40),
        )
        caps = {"max_running": 4, "role_limits": {"generator": 2, "reviewer": 1}, "aging_per_second": 0}
        c1, _ = self.claim(**caps)
        c2, _ = self.claim(**caps)
        c3, _ = self.claim(**caps)
        self.assertEqual([c1["task"]["role"], c2["task"]["role"]], ["generator", "generator"])
        # Even though reviewer has lower priority, role caps prevent double-booking it
        # while allowing limited role-share progress.
        self.assertEqual(c3["task"]["dedup_key"], "r1")
        c4, blocked = self.claim(**caps)
        self.assertIsNone(c4)
        self.assertTrue(blocked and blocked.startswith("concurrency:role:"), blocked)

    def test_wip_backpressure_and_dependency_propagation(self):
        self.plan(task("g1", role="generator"), task("g2", role="generator"), task("g3", role="generator"))
        res = self.plan(
            task("g4", role="generator"),
            task("g5", role="generator"),
            task("dep", role="checker", depends_on=["g4"]),
            role_wip_limits={"generator": 3},
        )
        self.assertEqual(res["created"], [])
        reasons = {s["key"]: s["reason"] for s in res["skipped"]}
        self.assertEqual(reasons["g4"], "role_wip:generator")
        self.assertEqual(reasons["g5"], "role_wip:generator")
        self.assertEqual(reasons["dep"], "dependency_throttled:g4")
        # Finish one generator task; outstanding generator WIP drops to 2.
        c, _ = self.claim(max_running=1)
        self.finish(c)
        res2 = self.plan(
            task("g4", role="generator"),
            task("g5", role="generator"),
            task("dep", role="checker", depends_on=["g4"]),
            role_wip_limits={"generator": 3},
        )
        self.assertEqual(set(res2["created"]), {"g4", "dep"})
        self.assertEqual([(s["key"], s["reason"]) for s in res2["skipped"]], [("g5", "role_wip:generator")])

    def test_max_pending_backpressure(self):
        res = self.plan(task("a", role="r"), task("b", role="r"), max_pending=1)
        self.assertEqual(res["created"], ["a"])
        self.assertEqual(res["skipped"], [{"key": "b", "reason": "max_pending"}])

    def test_upstream_guard_throttles_generation_when_review_backlog_high(self):
        self.plan(
            task("r1", role="reviewer", priority=50),
            task("r2", role="reviewer", priority=50),
            task("r3", role="reviewer", priority=50),
            task("g1", role="generator", priority=101),
            task("g2", role="generator", priority=100),
        )
        guards = [{"upstream_role": "generator", "downstream_role": "reviewer", "max_downstream_ready": 2}]
        opts = {"max_running": 2, "role_limits": {"reviewer": 1}, "upstream_guards": guards, "aging_per_second": 0}
        c1, _ = self.claim(**opts)
        self.assertEqual(c1["task"]["role"], "reviewer")
        # r2+r3 remain ready (2 >= limit) and generator workers are therefore held back.
        c2, blocked = self.claim(**opts)
        self.assertIsNone(c2)
        self.assertEqual(blocked, "upstream_guard:generator->reviewer")
        self.finish(c1)
        # Still two pending reviewers, so reviewer capacity gets refilled first.
        c3, _ = self.claim(**opts)
        self.assertEqual(c3["task"]["role"], "reviewer")
        # Now only one reviewer is pending (below threshold); generator work resumes.
        c4, _ = self.claim(**opts)
        self.assertEqual(c4["task"]["role"], "generator")
        self.assertEqual(c4["task"]["dedup_key"], "g1")

    def test_unmet_dependency_blocks_and_dependency_failure_is_reported(self):
        self.plan(task("a"), task("b", depends_on=["a"]))
        c, _ = self.claim(max_running=1)
        self.store.fail_attempt(c["attempt_id"], c["lease_token"], error_code="PERMANENT", error_message="boom", error_class="permanent", retryable=False)
        c2, blocked = self.claim(max_running=1)
        self.assertIsNone(c2)
        self.assertEqual(blocked, "dependency:failed")


if __name__ == "__main__":
    unittest.main()
