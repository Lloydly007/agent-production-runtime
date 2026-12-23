"""CLI, read-only reporting, event export and database recovery tests."""
from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from tests.support import REPO_ROOT, make_config
from apr.metrics import ReadOnlyDB, build_report, verify_runtime
from apr.store import Store
from apr.util import sha256_file


def run_cli(*args, timeout=30):
    return subprocess.run([sys.executable, "-m", "apr", *args], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=timeout)


class CliAndReportingTests(unittest.TestCase):
    def setUp(self):
        self.tmp_obj = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmp_obj.name)
        self.cfg = make_config(
            self.tmp,
            backends={"mock": {"type": "mock"}}, default_backend="mock",
            python_paths=[str(REPO_ROOT)],
            scheduler={"max_running": 2, "lease_ms": 3000, "heartbeat_interval_ms": 250, "poll_interval_ms": 15},
            runtime={"exit_when_idle": True, "idle_grace_ms": 100, "metrics_interval_ms": 20, "db_busy_retry_ms": 500},
        )

    def tearDown(self):
        self.tmp_obj.cleanup()

    def test_cli_init_submit_run_status_report_events_verify(self):
        spec_file = self.tmp / "tasks.json"
        spec_file.write_text(json.dumps([
            {"dedup_key": "cli1", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 1, "logical_key": "cli:1", "delay_ms": 20}},
            {"dedup_key": "cli2", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 2, "logical_key": "cli:2", "delay_ms": 20}},
        ]), encoding="utf-8")
        p = run_cli("--config", str(self.cfg.path), "init")
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertTrue(json.loads(p.stdout)["ok"])
        p = run_cli("--config", str(self.cfg.path), "submit", "--file", str(spec_file))
        self.assertEqual(p.returncode, 0, p.stderr)
        out = json.loads(p.stdout)
        self.assertEqual(out["created"], ["cli1", "cli2"])
        # Submitting identical specs again is idempotent.
        p2 = run_cli("--config", str(self.cfg.path), "submit", "--file", str(spec_file))
        self.assertEqual(p2.returncode, 0, p2.stderr)
        self.assertEqual(json.loads(p2.stdout)["created"], [])
        p = run_cli("--config", str(self.cfg.path), "run", "--exit-when-idle")
        self.assertEqual(p.returncode, 0, p.stderr)
        run_out = json.loads(p.stdout)
        self.assertEqual(run_out["summary"]["tasks_succeeded"], 2)
        p = run_cli("--config", str(self.cfg.path), "status")
        self.assertEqual(p.returncode, 0, p.stderr)
        st = json.loads(p.stdout)
        self.assertEqual(st["task_counts"], {"succeeded": 2})
        self.assertEqual(st["configured_max_running"], 2)
        self.assertEqual(st["artifact_versions"], 2)
        self.assertTrue(st["initialized"])
        report_json = self.tmp / "reports" / "report.json"
        report_md = self.tmp / "reports" / "report.md"
        p = run_cli("--config", str(self.cfg.path), "report", "--out", str(report_json))
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertTrue(report_json.is_file())
        p = run_cli("--config", str(self.cfg.path), "report", "--out", str(report_md))
        self.assertEqual(p.returncode, 0, p.stderr)
        md = report_md.read_text(encoding="utf-8")
        for section in ("# APR runtime report", "## Tasks and effective outputs", "## Timings", "## Usage and resource efficiency", "## Concurrency (sampled, distinct measures)", "## Workflow critical path", "## Integrity"):
            self.assertIn(section, md)
        rep = json.loads(report_json.read_text(encoding="utf-8"))
        self.assertEqual(rep["tasks"]["by_status"], {"succeeded": 2})
        self.assertEqual(rep["artifacts"]["versions"], 2)
        self.assertEqual(rep["usage"]["reported"]["rows"], 2)
        self.assertEqual(rep["usage"]["reported"]["input_tokens"], 20)
        self.assertEqual(rep["usage"]["reported"]["output_tokens"], 40)
        self.assertEqual(rep["usage"]["reported"]["cache_read_tokens"], 10)
        self.assertEqual(rep["usage"]["estimated"]["rows"], 0)
        self.assertIsNone(rep["usage"]["estimated_total_tokens_per_effective_output"])
        self.assertEqual(rep["concurrency"]["configured_max_running"], 2)
        # Short mock handlers can finish between samples; the exact observed peak
        # is recorded on task state transitions independently of sample cadence.
        self.assertGreaterEqual(rep["concurrency"]["observed_peaks"]["active_workers"], 1)
        self.assertLessEqual(rep["concurrency"]["observed_peaks"]["active_workers"], 2)
        self.assertGreaterEqual(rep["concurrency"]["max_active_workers"], 0)
        self.assertLessEqual(rep["concurrency"]["max_active_workers"], 2)
        events_file = self.tmp / "events.jsonl"
        p = run_cli("--config", str(self.cfg.path), "events", "--out", str(events_file))
        self.assertEqual(p.returncode, 0, p.stderr)
        lines = [json.loads(x) for x in events_file.read_text(encoding="utf-8").splitlines() if x.strip()]
        kinds = {e["kind"] for e in lines}
        self.assertIn("task.enqueued", kinds)
        self.assertIn("task.succeeded", kinds)
        self.assertIn("artifact.version_created", kinds)
        self.assertTrue(all({"ts_ms", "ts", "kind", "data"} <= set(e) for e in lines))
        p = run_cli("--config", str(self.cfg.path), "verify")
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertTrue(json.loads(p.stdout)["ok"])
        # Filtering event export by kind works.
        filtered = self.tmp / "filtered.jsonl"
        p = run_cli("--config", str(self.cfg.path), "events", "--kind", "task.succeeded", "--out", str(filtered))
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertEqual(len(filtered.read_text(encoding="utf-8").splitlines()), 2)

    def test_status_report_and_verify_are_strictly_read_only(self):
        run = run_cli("--config", str(self.cfg.path), "submit", "--spec", json.dumps({"dedup_key": "ro1", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 1, "logical_key": "ro:1"}}))
        self.assertEqual(run.returncode, 0, run.stderr)
        run = run_cli("--config", str(self.cfg.path), "run", "--exit-when-idle")
        self.assertEqual(run.returncode, 0, run.stderr)
        db = self.cfg.db_path
        wal = Path(str(db) + "-wal")
        before = {
            "db_sha": sha256_file(db),
            "db_mtime": db.stat().st_mtime_ns,
            "wal_sha": sha256_file(wal) if wal.exists() else None,
            "wal_mtime": wal.stat().st_mtime_ns if wal.exists() else None,
        }
        for args in (("status",), ("report", "--json"), ("report", "--out", str(self.tmp / "ro-report.md")), ("verify",), ("events", "--out", str(self.tmp / "ro-events.jsonl"))):
            p = run_cli("--config", str(self.cfg.path), *args)
            self.assertEqual(p.returncode, 0, p.stderr)
        after = {
            "db_sha": sha256_file(db),
            "db_mtime": db.stat().st_mtime_ns,
            "wal_sha": sha256_file(wal) if wal.exists() else None,
            "wal_mtime": wal.stat().st_mtime_ns if wal.exists() else None,
        }
        self.assertEqual(before, after)

    def test_database_backup_restore_recovery_and_tamper_detection(self):
        # Build some durable state.
        run = run_cli("--config", str(self.cfg.path), "submit", "--spec", json.dumps([
            {"dedup_key": "b1", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 1, "logical_key": "backup:1"}},
            {"dedup_key": "b2", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 2, "logical_key": "backup:2"}},
        ]))
        self.assertEqual(run.returncode, 0, run.stderr)
        run = run_cli("--config", str(self.cfg.path), "run", "--exit-when-idle")
        self.assertEqual(run.returncode, 0, run.stderr)
        backup = self.tmp / "backup.sqlite"
        src = sqlite3.connect(str(self.cfg.db_path))
        dst = sqlite3.connect(str(backup))
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
        # Simulate losing the live database and restoring from the online backup.
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(self.cfg.db_path) + suffix)
            if p.exists():
                p.unlink()
        shutil.copy2(backup, self.cfg.db_path)
        verify = verify_runtime(self.cfg)
        self.assertTrue(verify["ok"], verify)
        rep = build_report(self.cfg)
        self.assertEqual(rep["tasks"]["by_status"], {"succeeded": 2})
        # Add a new task after restore; recovery state continues cleanly.
        run = run_cli("--config", str(self.cfg.path), "submit", "--spec", json.dumps({"dedup_key": "b3", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 3, "logical_key": "backup:3"}}))
        self.assertEqual(run.returncode, 0, run.stderr)
        run = run_cli("--config", str(self.cfg.path), "run", "--exit-when-idle")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(Store(self.cfg.db_path).task_plan_counts()["by_status"], {"succeeded": 3})
        # Tamper with a CAS blob: verify must fail and identify the blob.
        blob = Store(self.cfg.db_path).get_head("backup:1")["digest"]
        path = self.cfg.artifacts_dir / "blobs" / blob[:2] / blob
        import os

        os.chmod(path, 0o644)
        path.write_text("corrupted", encoding="utf-8")
        bad = run_cli("--config", str(self.cfg.path), "verify")
        self.assertEqual(bad.returncode, 1, bad.stdout + bad.stderr)
        result = json.loads(bad.stdout)
        self.assertFalse(result["ok"])
        self.assertIn(blob, result["corrupt_blobs"])

    def test_status_on_uninitialized_runtime_does_not_create_db(self):
        base = self.tmp / "uninit"
        cfg = make_config(base, scheduler={"max_running": 3})
        self.assertFalse(cfg.db_path.exists())
        p = run_cli("--config", str(cfg.path), "status")
        self.assertEqual(p.returncode, 0, p.stderr)
        st = json.loads(p.stdout)
        self.assertFalse(st["initialized"])
        self.assertEqual(st["configured_max_running"], 3)
        self.assertFalse(cfg.db_path.exists(), "read-only status unexpectedly created the database")


if __name__ == "__main__":
    unittest.main()
