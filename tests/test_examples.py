"""End-to-end tests for the three independent application examples."""
from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path

from tests.support import REPO_ROOT
from apr.config import load_config
from apr.metrics import build_report, verify_runtime
from apr.runtime import Runtime


def run_example(name: str, base: Path):
    raw = json.loads((REPO_ROOT / "examples" / "configs" / name).read_text(encoding="utf-8"))
    raw = copy.deepcopy(raw)
    raw["runtime_dir"] = str(base / "run")
    raw["python_paths"] = [str(REPO_ROOT)]
    cfg_path = base / "config.json"
    cfg_path.write_text(json.dumps(raw, ensure_ascii=False, indent=2), encoding="utf-8")
    cfg = load_config(cfg_path)
    rt = Runtime(cfg)
    summary = rt.run(max_seconds=30)
    return cfg, rt, summary


class ExampleWorkflowTests(unittest.TestCase):
    def test_example_a_knowledge_base_review_revision_submission(self):
        with tempfile.TemporaryDirectory() as td:
            cfg, rt, summary = run_example("kb_mock.json", Path(td))
            self.assertEqual(summary["reason"], "idle")
            store = rt.store
            tasks = {t["dedup_key"]: t for t in store.list_tasks()}
            self.assertEqual(len(tasks), 10)
            self.assertEqual(store.task_plan_counts()["by_status"], {"succeeded": 10})
            self.assertEqual(set(tasks), {
                "kb:photosynthesis:generate", "kb:mitosis:generate", "kb:osmosis:generate", "kb:respiration:generate",
                "kb:photosynthesis:audit:v1", "kb:mitosis:audit:v1", "kb:osmosis:audit:v1", "kb:respiration:audit:v1",
                "kb:osmosis:revise:from-v1", "kb:osmosis:audit:v2",
            })
            self.assertTrue(tasks["kb:osmosis:revise:from-v1"]["is_rework"])
            self.assertEqual(len(store.list_submissions()), 4)
            self.assertEqual(sorted(s["logical_key"] for s in store.list_submissions()), ["kb-item:mitosis", "kb-item:osmosis", "kb-item:photosynthesis", "kb-item:respiration"])
            versions = store.list_versions("kb-item:osmosis")
            self.assertEqual([v["version"] for v in versions], [1, 2])
            self.assertNotEqual(versions[0]["digest"], versions[1]["digest"])
            self.assertEqual(versions[1]["producer_role"], "generator")
            # Old revise review is bound to v1 only; v2 has its own pass review and is the submitted digest.
            rev1 = store.latest_review(versions[0]["id"], "independent_review")
            rev2 = store.latest_review(versions[1]["id"], "independent_review")
            self.assertEqual(rev1["verdict"], "revise")
            self.assertEqual(rev1["artifact_digest"], versions[0]["digest"])
            self.assertEqual(rev2["verdict"], "pass")
            self.assertEqual(rev2["artifact_digest"], versions[1]["digest"])
            sub = store.get_submission_for_version(versions[1]["id"])
            self.assertEqual(sub["artifact_digest"], versions[1]["digest"])
            self.assertEqual(store.get_submission_for_version(versions[0]["id"]), None)
            rubric = store.get_head("kb-item:osmosis")
            payload = rt.artifacts.read_json(rubric["digest"])
            self.assertEqual(payload["correct_index"], 0)
            report = build_report(cfg)
            self.assertAlmostEqual(report["tasks"]["rework_rate"], 0.1)
            self.assertEqual(report["artifacts"]["reviews_by_gate_verdict"], {"independent_review": {"pass": 4, "revise": 1}})
            self.assertEqual(report["usage"]["reported"]["rows"], 0)
            self.assertEqual(report["usage"]["estimated"]["rows"], 10)
            self.assertIsNone(report["usage"]["reported_total_tokens_per_effective_output"])
            self.assertEqual(report["usage"]["estimated_total_tokens_per_effective_output"], 427.5)
            self.assertTrue(verify_runtime(cfg)["ok"])

    def test_example_b_code_patch_tests_and_independent_review(self):
        with tempfile.TemporaryDirectory() as td:
            cfg, rt, summary = run_example("code_process.json", Path(td))
            self.assertEqual(summary["reason"], "idle")
            store = rt.store
            tasks = store.list_tasks()
            self.assertEqual(len(tasks), 7)
            self.assertEqual(store.task_plan_counts()["by_status"], {"succeeded": 7})
            self.assertEqual(len(store.list_submissions()), 1)
            sub = store.list_submissions()[0]
            self.assertEqual(sub["logical_key"], "repo:patch")
            patch_head = store.get_head("repo:patch")
            patch = rt.artifacts.read_json(patch_head["digest"])
            self.assertEqual(patch["edits"], [{"file": "calculator.py", "old": "    return a - b", "new": "    return a + b"}])
            self.assertEqual(patch["allowed_files"], ["README.md", "calculator.py", "test_calculator.py"])
            reviews = store.list_reviews(patch_head["artifact_version_id"])
            self.assertEqual({r["gate"]: r["verdict"] for r in reviews}, {"tests_passed": "pass", "independent_review": "pass"})
            self.assertTrue(all(r["artifact_digest"] == patch_head["digest"] for r in reviews))
            self.assertEqual(sorted(r["reviewer_role"] for r in reviews), ["reviewer", "verifier"])
            report_head = store.get_head("repo:test-report:v1")
            report_payload = rt.artifacts.read_json(report_head["digest"])
            self.assertTrue(report_payload["tests_passed"])
            self.assertEqual(report_payload["returncode"], 0)
            self.assertEqual(report_payload["applied_edits"], 1)
            verify = verify_runtime(cfg)
            self.assertTrue(verify["ok"], verify)

    def test_example_c_research_plan_evidence_validation_and_revision(self):
        with tempfile.TemporaryDirectory() as td:
            cfg, rt, summary = run_example("research_mock.json", Path(td))
            self.assertEqual(summary["reason"], "idle")
            store = rt.store
            tasks = store.list_tasks()
            self.assertEqual(len(tasks), 14)
            self.assertEqual(store.task_plan_counts()["by_status"], {"succeeded": 14})
            self.assertEqual(len(store.list_submissions()), 1)
            self.assertEqual(len(store.list_versions("research:report")), 2)
            report_head = store.get_head("research:report")
            v2_id = report_head["artifact_version_id"]
            self.assertEqual(report_head["version"], 2)
            old_version = store.list_versions("research:report")[0]
            old_review = store.latest_review(old_version["id"], "independent_review")
            new_review = store.latest_review(v2_id, "independent_review")
            self.assertEqual(old_review["verdict"], "revise")
            self.assertEqual(new_review["verdict"], "pass")
            self.assertEqual(new_review["artifact_digest"], report_head["digest"])
            sub = store.get_submission_for_version(v2_id)
            self.assertEqual(sub["artifact_digest"], report_head["digest"])
            report_payload = rt.artifacts.read_json(report_head["digest"])
            self.assertEqual({c["source_id"] for c in report_payload["citations"]}, {"field_cooling", "evapotranspiration", "equity", "maintenance"})
            # Every evidence artifact has a passing grounding review bound to its exact digest.
            for sid in ("field_cooling", "evapotranspiration", "equity", "maintenance"):
                head = store.get_head(f"research:evidence:{sid}")
                rv = store.latest_review(head["artifact_version_id"], "evidence_verified")
                self.assertEqual(rv["verdict"], "pass")
                self.assertEqual(rv["artifact_digest"], head["digest"])
            self.assertEqual(len(store.list_heads()), 7)
            self.assertEqual(len(rt.store._read(lambda conn: [dict(x) for x in conn.execute("SELECT id FROM artifact_versions")])), 8)
            self.assertEqual(sum(1 for r in store._read(lambda conn: [dict(x) for x in conn.execute("SELECT gate,verdict FROM reviews")]) if r["gate"] == "evidence_verified"), 4)
            self.assertTrue(verify_runtime(cfg)["ok"])


if __name__ == "__main__":
    unittest.main()
