"""Accelerated many-task simulation with latency, transient faults and role caps."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from tests.simulation_app import run_simulation
from apr.metrics import build_report, verify_runtime


class SimulationTests(unittest.TestCase):
    def test_many_tasks_retries_roles_and_quality_gates(self):
        with tempfile.TemporaryDirectory() as td:
            cfg, rt, summary = run_simulation(td, items=40, seed=7)
            self.assertEqual(summary["reason"], "idle")
            self.assertEqual(summary["remaining_active"], 0)
            store = rt.store
            counts = {t["dedup_key"]: t for t in store.list_tasks()}
            self.assertEqual(len(counts), 120)
            self.assertEqual(store.task_plan_counts()["by_status"], {"succeeded": 120})
            by_type: dict[str, int] = {}
            for t in counts.values():
                by_type[t["task_type"]] = by_type.get(t["task_type"], 0) + 1
                self.assertEqual(t["status"], "succeeded")
            self.assertEqual(by_type, {"generate": 40, "check": 40, "review": 40})
            retried = [t for t in counts.values() if t["attempts"] > 1]
            self.assertGreater(len(retried), 0)
            self.assertTrue(all(t["attempts"] == 2 for t in retried))
            self.assertTrue(all(t["task_type"] == "generate" for t in retried))
            self.assertEqual(len(store.list_submissions()), 40)
            self.assertEqual(len(store.list_heads()), 40)
            self.assertEqual(sum(v["version"] for v in store.list_heads()), 40)
            reviews = store._read(lambda conn: [dict(r) for r in conn.execute("SELECT gate, verdict FROM reviews")])
            self.assertEqual(len(reviews), 80)
            self.assertEqual({(r["gate"], r["verdict"]) for r in reviews}, {("checked", "pass"), ("independent_review", "pass")})
            self.assertEqual({u["source"] for u in store.list_usage()}, {"estimated"})
            report = build_report(cfg)
            self.assertEqual(report["tasks"]["by_status"], {"succeeded": 120})
            self.assertEqual(report["tasks"]["failed_tasks"], 0)
            self.assertGreater(report["tasks"]["tasks_with_retries"], 0)
            self.assertEqual(report["artifacts"]["effective_outputs"], 40)
            self.assertEqual(report["artifacts"]["submissions"], 40)
            self.assertEqual(report["usage"]["reported"]["rows"], 0)
            self.assertEqual(report["usage"]["estimated"]["rows"], len(retried) + 120)
            self.assertIsNotNone(report["usage"]["estimated_total_tokens_per_effective_output"])
            self.assertIsNone(report["usage"]["reported_total_tokens_per_effective_output"])
            conc = report["concurrency"]
            self.assertEqual(conc["configured_max_running"], 8)
            self.assertGreaterEqual(conc["samples"], 1)
            self.assertLessEqual(conc["max_active_workers"], 8)
            self.assertGreaterEqual(conc["max_active_workers"], 1)
            self.assertGreaterEqual(conc["max_awaiting_ingest"], 1)
            self.assertGreaterEqual(conc["max_db_running"], conc["max_active_workers"])
            self.assertLessEqual(conc["max_db_running"], 8)
            self.assertGreaterEqual(conc["observed_peaks"]["active_workers"], 1)
            self.assertGreaterEqual(conc["observed_peaks"]["awaiting_ingest"], 1)
            self.assertGreaterEqual(conc["observed_peaks"]["active_workers"], conc["max_active_workers"])
            self.assertTrue(report["workflow_critical_path"]["available"])
            self.assertGreater(report["workflow_critical_path"]["total_duration_ms"], 0)
            self.assertTrue(verify_runtime(cfg)["ok"])
            # No duplicate attempt consumption ledger rows; each attempt accounted once.
            usage = store.list_usage()
            attempts = store._read(lambda conn: [dict(r) for r in conn.execute("SELECT id FROM task_attempts")])
            self.assertEqual(len(usage), len(attempts))
            self.assertEqual(len({u["attempt_id"] for u in usage}), len(attempts))


if __name__ == "__main__":
    unittest.main()
