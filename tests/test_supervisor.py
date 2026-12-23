"""Supervisor lifecycle tests using real host and supervisor processes."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import psutil

from tests.support import REPO_ROOT, make_config, wait_until
from apr.metrics import verify_runtime
from apr.proc import terminate_process_tree
from apr.store import Store
from apr.util import read_json


def supervisor_cmd(cfg_path, *args):
    return [sys.executable, "-m", "apr", "--config", str(cfg_path), "supervise", *args]


class SupervisorProcessTests(unittest.TestCase):
    def setUp(self):
        self.tmp_obj = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmp_obj.name)

    def tearDown(self):
        self.tmp_obj.cleanup()

    def cfg(self, tasks, *, app_config=None, **overrides):
        defaults = {
            "application": "tests.support:slow_app",
            "app_config": {"tasks": tasks, **(app_config or {})},
            "backends": {"mock": {"type": "mock"}},
            "default_backend": "mock",
            "python_paths": [str(REPO_ROOT)],
            "scheduler": {"max_running": 2, "lease_ms": 4000, "heartbeat_interval_ms": 250, "poll_interval_ms": 15, "aging_per_second": 0.0},
            "runtime": {"exit_when_idle": True, "idle_grace_ms": 120, "metrics_interval_ms": 20, "db_busy_retry_ms": 500, "cancel_grace_ms": 300},
            "supervisor": {
                "host_epoch_seconds": 30.0, "drain_grace_seconds": 4.0, "max_host_rss_mb": 2048.0,
                "min_free_disk_mb": 1.0, "failure_threshold": 2, "restart_backoff_ms": 80,
                "max_restart_backoff_ms": 300, "heartbeat_stale_seconds": 6.0, "stop_on_idle": True,
                "pause_on_circuit_breaker": True, "host_start_timeout_seconds": 5.0,
            },
        }
        for k, v in overrides.items():
            if k in defaults and isinstance(defaults[k], dict) and isinstance(v, dict):
                defaults[k] = {**defaults[k], **v}
            else:
                defaults[k] = v
        return make_config(self.tmp, application=defaults["application"], app_config=defaults["app_config"], backends=defaults["backends"], default_backend=defaults["default_backend"], python_paths=defaults["python_paths"], scheduler=defaults["scheduler"], runtime=defaults["runtime"], supervisor=defaults["supervisor"])

    def read_state(self, cfg):
        try:
            if (cfg.state_dir / "supervisor.json").is_file():
                return read_json(cfg.state_dir / "supervisor.json")
        except Exception:
            pass
        return {}

    def spawn_supervisor(self, cfg, *args):
        return subprocess.Popen(supervisor_cmd(cfg.path, *args), cwd=str(REPO_ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def cleanup_proc(self, p):
        if p is None:
            return
        if p.poll() is None:
            try:
                terminate_process_tree(p.pid, grace_seconds=0.3, force=True)
            except Exception:
                pass
        try:
            p.wait(timeout=3)
        except Exception:
            pass

    def events(self, cfg):
        if not (cfg.log_dir / "supervisor-events.jsonl").is_file():
            return []
        out = []
        for line in (cfg.log_dir / "supervisor-events.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                out.append(json.loads(line))
            except Exception:
                pass
        return out

    # ------------------------------------------------------------------ controller lock / stop / drain
    def test_single_controller_lock_and_graceful_stop(self):
        tasks = [{"dedup_key": f"s{i}", "delay_ms": 500, "input": {"delay_ms": 500, "logical_key": f"stop:{i}"}} for i in range(4)]
        cfg = self.cfg(tasks, scheduler={"max_running": 2})
        p = self.spawn_supervisor(cfg, "--max-epochs", "10")
        try:
            self.assertTrue(wait_until(lambda: self.read_state(cfg).get("phase") == "ACTIVE" and self.read_state(cfg).get("host_pid"), timeout=8.0), "supervisor did not become ACTIVE")
            st = self.read_state(cfg)
            host_pid = int(st["host_pid"])
            self.assertTrue(psutil.pid_exists(host_pid))
            self.assertTrue(wait_until(lambda: (Store(cfg.db_path).task_plan_counts()["by_status"].get("running", 0) or 0) >= 1, timeout=5.0))
            # A second supervisor and a foreground host must both be refused.
            second = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "1"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=15)
            self.assertEqual(second.returncode, 4, second.stdout + second.stderr)
            self.assertIn("CONTROLLER_LOCKED", second.stdout)
            second_host = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "run", "--exit-when-idle"], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=15)
            self.assertEqual(second_host.returncode, 4, second_host.stdout + second_host.stderr)
            self.assertIn("CONTROLLER_LOCKED", second_host.stdout)
            # Request graceful stop from another process: active workers finish, no new work is claimed.
            stop = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "stop", "--reason", "test_graceful_stop"], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=10)
            self.assertEqual(stop.returncode, 0, stop.stderr)
            out, err = p.communicate(timeout=15)
            self.assertEqual(p.returncode, 0, out + err)
            result = json.loads(out)
            self.assertEqual(result["phase"], "STOPPED")
            self.assertEqual(result["reason"], "stop_requested")
            st_final = self.read_state(cfg)
            self.assertEqual(st_final["phase"], "STOPPED")
            self.assertFalse(psutil.pid_exists(host_pid))
            store = Store(cfg.db_path)
            counts = store.task_plan_counts()["by_status"]
            self.assertGreaterEqual(counts.get("succeeded", 0), 1)
            self.assertEqual(counts.get("failed", 0), 0)
            attempts = store._read(lambda conn: [dict(r) for r in conn.execute("SELECT status FROM task_attempts")])
            self.assertTrue(attempts)
            self.assertTrue(all(a["status"] == "succeeded" for a in attempts), f"unexpected abandoned attempt: {attempts}")
            self.assertFalse((cfg.state_dir / "host_drain.json").exists())
            self.assertFalse((cfg.state_dir / "stop.request").exists())
            ev = self.events(cfg)
            self.assertTrue(any(e.get("kind") == "drain_requested" and e.get("reason") == "supervisor_stop" for e in ev))
            self.assertIn("host_finished", {e.get("kind") for e in ev})
            self.assertTrue(verify_runtime(cfg)["ok"])
        finally:
            self.cleanup_proc(p)

    # ------------------------------------------------------------------ epochs / maintenance / rolling
    def test_bounded_epochs_rolling_completion_and_between_host_maintenance(self):
        marker = self.tmp / "maintenance_marker.jsonl"
        tasks = [{"dedup_key": f"e{i}", "delay_ms": 240, "input": {"delay_ms": 240, "logical_key": f"epoch:{i}"}} for i in range(6)]
        cfg = self.cfg(
            tasks,
            app_config={"maintenance_marker": str(marker)},
            scheduler={"max_running": 2, "poll_interval_ms": 12},
            runtime={"exit_when_idle": True, "idle_grace_ms": 150, "metrics_interval_ms": 20},
            supervisor={"host_epoch_seconds": 0.45, "drain_grace_seconds": 3.0, "max_host_rss_mb": 2048.0, "min_free_disk_mb": 1.0, "heartbeat_stale_seconds": 5.0},
        )
        res = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "10"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=40)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual(out["phase"], "STOPPED")
        self.assertEqual(out["reason"], "idle")
        st = self.read_state(cfg)
        self.assertGreaterEqual(st["epochs_started"], 2, f"expected multiple bounded host epochs: {st}")
        self.assertEqual(st["epochs_completed"], st["epochs_started"])
        store = Store(cfg.db_path)
        counts = store.task_plan_counts()["by_status"]
        self.assertEqual(counts, {"succeeded": 6})
        self.assertEqual(len(store.list_heads()), 6)
        for t in store.list_tasks():
            self.assertEqual(t["attempts"], 1)
        # Maintenance hook ran after every host epoch, while the supervisor was in
        # MAINTENANCE phase with no host process alive.
        lines = [json.loads(x) for x in marker.read_text(encoding="utf-8").splitlines() if x.strip()]
        self.assertEqual(len(lines), st["epochs_started"])
        self.assertTrue(all(x["phase"] == "MAINTENANCE" for x in lines), lines)
        self.assertEqual([x["epoch"] for x in lines], list(range(1, st["epochs_started"] + 1)))
        host_logs = sorted(cfg.log_dir.glob("host-epoch-*.stdout.log"))
        self.assertEqual(len(host_logs), st["epochs_started"])
        self.assertTrue(verify_runtime(cfg)["ok"])

    def test_supervisor_restart_resumes_pending_without_duplicate_results(self):
        tasks = [{"dedup_key": f"r{i}", "delay_ms": 500, "input": {"delay_ms": 500, "logical_key": f"restart:{i}"}} for i in range(4)]
        cfg = self.cfg(
            tasks,
            scheduler={"max_running": 1, "poll_interval_ms": 12},
            runtime={"exit_when_idle": True, "idle_grace_ms": 120, "metrics_interval_ms": 20},
            supervisor={"host_epoch_seconds": 0.55, "drain_grace_seconds": 2.5, "max_host_rss_mb": 2048.0, "min_free_disk_mb": 1.0, "heartbeat_stale_seconds": 5.0},
        )
        first = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "1"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=25)
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        out1 = json.loads(first.stdout)
        self.assertEqual(out1["reason"], "max_epochs")
        store = Store(cfg.db_path)
        counts1 = store.task_plan_counts()["by_status"]
        self.assertGreaterEqual(counts1.get("succeeded", 0), 1, counts1)
        self.assertLess(counts1.get("succeeded", 0), 4, counts1)
        self.assertEqual(counts1.get("failed", 0), 0)
        # Second supervisor continues from durable state and finishes the rest.
        second = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "10"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=35)
        self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
        out2 = json.loads(second.stdout)
        self.assertEqual(out2["reason"], "idle")
        counts2 = store.task_plan_counts()["by_status"]
        self.assertEqual(counts2, {"succeeded": 4})
        self.assertEqual(len(store.list_versions("restart:0")), 1)
        self.assertEqual(sum(len(store.list_versions(f"restart:{i}")) for i in range(4)), 4)
        self.assertEqual(store._read(lambda conn: conn.execute("SELECT COUNT(*) FROM task_attempts").fetchone()[0]), 4)
        self.assertEqual(store._read(lambda conn: conn.execute("SELECT SUM(CASE WHEN attempts > 1 THEN 1 ELSE 0 END) FROM tasks").fetchone()[0]), 0)
        self.assertTrue(verify_runtime(cfg)["ok"])

    # ------------------------------------------------------------------ resource guards
    def test_memory_guard_requests_drain_and_finishes_active_tasks(self):
        tasks = [{"dedup_key": "m0", "input": {"mode": "memory_hog", "allocate_mb": 180, "delay_ms": 500, "logical_key": "mem:0"}}]
        cfg = self.cfg(
            tasks,
            backends={"process": {"type": "process"}},
            default_backend="process",
            scheduler={"max_running": 2, "poll_interval_ms": 12},
            runtime={"exit_when_idle": True, "idle_grace_ms": 150, "metrics_interval_ms": 20, "cancel_grace_ms": 500},
            supervisor={"host_epoch_seconds": 30.0, "drain_grace_seconds": 4.0, "max_host_rss_mb": 90.0, "min_free_disk_mb": 1.0, "heartbeat_stale_seconds": 5.0},
        )
        res = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "4"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=35)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        ev = self.events(cfg)
        guard_events = [e for e in ev if e.get("kind") == "drain_requested" and e.get("reason") == "memory_guard"]
        self.assertGreaterEqual(len(guard_events), 1, ev)
        store = Store(cfg.db_path)
        counts = store.task_plan_counts()["by_status"]
        self.assertEqual(counts, {"succeeded": 1})
        self.assertEqual(store.list_tasks()[0]["attempts"], 1)
        self.assertTrue(verify_runtime(cfg)["ok"])

    def test_disk_guard_pauses_before_host_launch_and_blocks_claims(self):
        tasks = [{"dedup_key": "d0", "delay_ms": 50, "input": {"delay_ms": 50, "logical_key": "disk:0"}}]
        cfg = self.cfg(
            tasks,
            supervisor={"min_free_disk_mb": 1_000_000_000.0, "max_host_rss_mb": 2048.0, "host_epoch_seconds": 10.0, "drain_grace_seconds": 2.0},
        )
        store = Store(cfg.db_path)
        store.apply_plan("slow-scripted", "slow-v1", [{"dedup_key": "d0", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"delay_ms": 50, "logical_key": "disk:0"}}])
        res = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "2", "--max-seconds", "1.0"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual(out["epochs_started"], 0)
        st = self.read_state(cfg)
        self.assertEqual(st["epochs_started"], 0)
        self.assertEqual(st["pause"]["reason"], "supervisor_disk_guard")
        paused = store.is_paused()
        self.assertIsNotNone(paused)
        self.assertEqual(paused["reason"], "supervisor_disk_guard")
        t = store.get_task_by_key("slow-scripted", "d0")
        self.assertEqual(t["status"], "pending")
        self.assertEqual(t["attempts"], 0)
        self.assertEqual(list(cfg.log_dir.glob("host-epoch-*.stdout.log")), [])

    # ------------------------------------------------------------------ failures / circuit breaker / pause gate
    def test_circuit_breaker_after_consecutive_host_failures(self):
        cfg = self.cfg(
            [],
            app_config={"fail_plan": True},
            supervisor={"failure_threshold": 2, "restart_backoff_ms": 40, "max_restart_backoff_ms": 80, "host_epoch_seconds": 10.0, "drain_grace_seconds": 2.0, "heartbeat_stale_seconds": 5.0},
        )
        res = subprocess.run(supervisor_cmd(cfg.path, "--max-epochs", "5"), cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=25)
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual(out["phase"], "CIRCUIT_OPEN")
        self.assertEqual(out["reason"], "circuit_breaker")
        self.assertEqual(out["epochs_started"], 2)
        st = self.read_state(cfg)
        self.assertEqual(st["phase"], "CIRCUIT_OPEN")
        self.assertEqual(st["consecutive_failures"], 2)
        self.assertEqual(st["epochs_started"], 2)
        store = Store(cfg.db_path)
        paused = store.is_paused()
        self.assertIsNotNone(paused)
        self.assertEqual(paused["reason"], "supervisor_circuit_breaker")
        host_finished = [e for e in self.events(cfg) if e.get("kind") == "host_finished"]
        self.assertEqual(len(host_finished), 2)
        self.assertTrue(all(e["clean"] is False for e in host_finished))
        self.assertTrue((cfg.log_dir / "host-errors.log").is_file())
        self.assertFalse(any(e.get("kind") == "host_started" and e.get("epoch") == 3 for e in self.events(cfg)))

    def test_pause_gate_blocks_claims_until_resumed(self):
        tasks = [{"dedup_key": "p0", "delay_ms": 80, "input": {"delay_ms": 80, "logical_key": "pause:0"}}, {"dedup_key": "p1", "delay_ms": 80, "input": {"delay_ms": 80, "logical_key": "pause:1"}}]
        cfg = self.cfg(tasks)
        Store(cfg.db_path)
        store = Store(cfg.db_path)
        store.apply_plan("slow-scripted", "slow-v1", [
            {"dedup_key": "p0", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"delay_ms": 80, "logical_key": "pause:0"}},
            {"dedup_key": "p1", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"delay_ms": 80, "logical_key": "pause:1"}},
        ])
        res = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "pause", "--reason", "test_pause"], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=10)
        self.assertEqual(res.returncode, 0, res.stderr)
        run1 = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "run", "--exit-when-idle"], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=20)
        self.assertEqual(run1.returncode, 0, run1.stderr)
        out1 = json.loads(run1.stdout)
        self.assertEqual(out1["summary"]["reason"], "paused")
        self.assertEqual(out1["summary"]["tasks_claimed"], 0)
        self.assertEqual(store.task_plan_counts()["by_status"], {"pending": 2})
        res2 = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "resume"], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=10)
        self.assertEqual(res2.returncode, 0, res2.stderr)
        run2 = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "run", "--exit-when-idle"], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=20)
        self.assertEqual(run2.returncode, 0, run2.stderr)
        self.assertEqual(store.task_plan_counts()["by_status"], {"succeeded": 2})
        self.assertIsNone(store.is_paused())


if __name__ == "__main__":
    unittest.main()
