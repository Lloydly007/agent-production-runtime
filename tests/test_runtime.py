"""Runtime integration tests with mock and real subprocess workers."""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

import psutil

from tests.support import EchoApp, REPO_ROOT, make_config, wait_until
from apr.application import Application
from apr.backends.base import RunControl
from apr.metrics import build_report, verify_runtime
from apr.model import Usage
from apr.runtime import Runtime
from apr.store import Store
from apr.util import atomic_write_json


class InstrumentedApp(EchoApp):
    def __init__(self, config=None):
        super().__init__(config)
        self.events: list[tuple[str, str, float]] = []
        self.lock = threading.Lock()
        self.current = 0
        self.max_current = 0

    def execute(self, ctx):
        label = str(ctx.input.get("label") or ctx.task_id)
        with self.lock:
            self.current += 1
            self.max_current = max(self.max_current, self.current)
            self.events.append(("start", label, time.monotonic()))
        ctx.sleep(int(ctx.input.get("delay_ms", 0)) / 1000.0)
        with self.lock:
            self.current -= 1
            self.events.append(("end", label, time.monotonic()))
        ctx.write_artifact(str(ctx.input.get("logical_key") or f"inst:{label}"), {"label": label}, kind="inst", schema_version="inst/v1")
        ctx.set_result({"label": label})
        ctx.set_usage(Usage.reported(input_tokens=5, output_tokens=5, model_calls=1, agent_starts=1))


class FlakyApp(EchoApp):
    def __init__(self, config=None):
        super().__init__(config)
        self.counts: dict[str, int] = {}
        self.lock = threading.Lock()

    def execute(self, ctx):
        with self.lock:
            n = self.counts.get(ctx.task_id, 0) + 1
            self.counts[ctx.task_id] = n
        fail_first = int(ctx.input.get("fail_first", 0))
        if n <= fail_first:
            ctx.set_usage(Usage.reported(input_tokens=3, output_tokens=4, model_calls=1, agent_starts=1))
            ctx.fail("INJECTED_TRANSIENT", f"attempt {n}", error_class=str(ctx.input.get("fail_class") or "transient"), retryable=None)
        ctx.write_artifact(str(ctx.input.get("logical_key") or f"flaky:{ctx.task_id}"), {"attempt": n, "value": ctx.input.get("value")}, kind="flaky", schema_version="flaky/v1")
        ctx.set_result({"attempt": n})
        ctx.set_usage(Usage.reported(input_tokens=7, output_tokens=8, model_calls=1, agent_starts=1))


class BarrierApp(EchoApp):
    def __init__(self, config=None):
        super().__init__(config)
        self.barrier = threading.Barrier(2)

    def execute(self, ctx):
        self.barrier.wait(timeout=3.0)
        super().execute(ctx)


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp_obj = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmp_obj.name)

    def tearDown(self):
        self.tmp_obj.cleanup()

    def runtime(self, *, app_config=None, app=None, **cfg_kwargs):
        defaults = {
            "runtime": {"exit_when_idle": True, "idle_grace_ms": 120, "metrics_interval_ms": 15, "db_busy_retry_ms": 500, "cancel_grace_ms": 250},
            "scheduler": {"max_running": 2, "lease_ms": 4000, "heartbeat_interval_ms": 300, "poll_interval_ms": 15, "aging_per_second": 0.0},
        }
        for k, v in cfg_kwargs.items():
            if k in defaults and isinstance(defaults[k], dict) and isinstance(v, dict):
                defaults[k] = {**defaults[k], **v}
            else:
                defaults[k] = v
        cfg = make_config(self.tmp, app_config=app_config or {}, **defaults)
        rt = Runtime(cfg, app=app)
        return cfg, rt

    def submit(self, rt, *specs):
        return rt.store.apply_plan(rt.workflow_id, rt.app_config_version, list(specs))

    # ------------------------------------------------------------------ rolling refill
    def test_rolling_refill_before_batch_end(self):
        app = InstrumentedApp()
        cfg, rt = self.runtime(app=app, scheduler={"max_running": 2, "poll_interval_ms": 10})
        self.submit(
            rt,
            {"dedup_key": "a", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"label": "A", "delay_ms": 200, "logical_key": "inst:A"}},
            {"dedup_key": "b", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"label": "B", "delay_ms": 750, "logical_key": "inst:B"}},
            {"dedup_key": "c", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"label": "C", "delay_ms": 200, "logical_key": "inst:C"}},
            {"dedup_key": "d", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"label": "D", "delay_ms": 150, "logical_key": "inst:D"}},
        )
        summary = rt.run()
        self.assertEqual(summary["reason"], "idle")
        self.assertEqual(summary["tasks_succeeded"], 4)
        self.assertEqual(app.max_current, 2)
        ends = {label: t for kind, label, t in app.events if kind == "end"}
        starts = {label: t for kind, label, t in app.events if kind == "start"}
        # C and D must start before B (the long batch tail) finishes: tail slots do not idle.
        self.assertLess(starts["C"], ends["B"])
        self.assertLess(starts["D"], ends["B"])
        attempts = rt.store._read(lambda conn: [dict(r) for r in conn.execute("SELECT refill_latency_ms FROM task_attempts ORDER BY claimed_at_ms, id")])
        self.assertGreaterEqual(sum(1 for a in attempts if a["refill_latency_ms"] is not None), 1)
        report = build_report(cfg)
        self.assertEqual(report["concurrency"]["max_active_workers"], 2)
        self.assertGreaterEqual(report["concurrency"]["max_db_running"], 2)
        self.assertTrue(verify_runtime(cfg)["ok"])

    # ------------------------------------------------------------------ retries / classification
    def test_transient_and_rate_limit_errors_retry_with_backoff(self):
        app = FlakyApp()
        cfg, rt = self.runtime(
            app=app,
            scheduler={
                "max_running": 3, "max_attempts": 4,
                "retry": {"base_delay_ms": 25, "factor": 2.0, "max_delay_ms": 80, "jitter_fraction": 0.0},
            },
        )
        self.submit(
            rt,
            {"dedup_key": "t1", "task_type": "echo", "role": "worker", "backend": "mock", "max_attempts": 4, "input": {"fail_first": 2, "fail_class": "transient", "logical_key": "retry:t1"}},
            {"dedup_key": "t2", "task_type": "echo", "role": "worker", "backend": "mock", "max_attempts": 4, "input": {"fail_first": 2, "fail_class": "rate_limited", "logical_key": "retry:t2"}},
        )
        summary = rt.run()
        self.assertEqual(summary["tasks_succeeded"], 2)
        self.assertEqual(summary["attempts_failed"], 4)
        tasks = rt.store.list_tasks()
        self.assertTrue(all(t["status"] == "succeeded" and t["attempts"] == 3 for t in tasks))
        attempts = rt.store._read(lambda conn: [dict(r) for r in conn.execute("SELECT * FROM task_attempts ORDER BY task_id, attempt_no")])
        self.assertEqual(len(attempts), 6)
        for tid in {a["task_id"] for a in attempts}:
            own = [a for a in attempts if a["task_id"] == tid]
            self.assertEqual([a["status"] for a in own], ["failed", "failed", "succeeded"])
            self.assertGreaterEqual(own[1]["claimed_at_ms"] - own[0]["committed_at_ms"], 20)
            # Nominal second retry delay is 50 ms; allow a few ms wall-clock rounding.
            self.assertGreaterEqual(own[2]["claimed_at_ms"] - own[1]["committed_at_ms"], 45)
        self.assertEqual(len(rt.store.list_events(kind="task.retry_scheduled")), 4)
        report = build_report(cfg)
        self.assertEqual(report["tasks"]["tasks_with_retries"], 2)
        self.assertEqual(report["attempts"]["by_error_class"], {"rate_limited": 2, "transient": 2})

    def test_permanent_and_validation_failures_do_not_retry(self):
        cfg, rt = self.runtime()
        self.submit(
            rt,
            {"dedup_key": "perm", "task_type": "echo", "role": "worker", "backend": "mock", "max_attempts": 3, "input": {"mode": "fail", "fail_class": "permanent", "retryable": False, "error_code": "PERM_BAD", "logical_key": "p"}},
            {"dedup_key": "invalid", "task_type": "echo", "role": "worker", "backend": "mock", "max_attempts": 3, "input": {"value": 1, "reject_validation": True, "logical_key": "bad:item"}},
            {"dedup_key": "child", "task_type": "echo", "role": "worker", "backend": "mock", "depends_on": ["perm"], "input": {"value": 2, "logical_key": "child:item"}},
        )
        summary = rt.run()
        self.assertEqual(summary["reason"], "idle")
        self.assertEqual(summary["last_blocked_reason"], "dependency:failed")
        tasks = {t["dedup_key"]: t for t in rt.store.list_tasks()}
        self.assertEqual(tasks["perm"]["status"], "failed")
        self.assertEqual(tasks["perm"]["attempts"], 1)
        self.assertEqual(tasks["perm"]["error_code"], "PERM_BAD")
        self.assertEqual(tasks["invalid"]["status"], "failed")
        self.assertEqual(tasks["invalid"]["attempts"], 1)
        self.assertEqual(tasks["invalid"]["error_code"], "VALIDATION_FAILED")
        self.assertEqual(tasks["invalid"]["error_class"], "contract")
        self.assertEqual(tasks["child"]["status"], "pending")
        self.assertEqual(tasks["child"]["attempts"], 0)
        self.assertEqual(rt.store.list_heads(), [])
        usage = rt.store.list_usage()
        # Failed attempts still record the tokens they consumed (reported by the handler).
        self.assertTrue(any(u["task_id"] == tasks["perm"]["id"] and u["source"] == "reported" and u["input_tokens"] == 3 for u in usage))

    def test_worker_process_crash_is_retried_then_failed(self):
        cfg, rt = self.runtime(
            backends={"proc": {"type": "process"}}, default_backend="proc",
            scheduler={"max_running": 1, "lease_ms": 3000, "heartbeat_interval_ms": 250},
        )
        self.submit(rt, {"dedup_key": "crash", "task_type": "echo", "role": "worker", "backend": "proc", "max_attempts": 2, "input": {"mode": "worker_crash"}})
        summary = rt.run()
        t = rt.store.get_task_by_key(rt.workflow_id, "crash")
        self.assertEqual(t["status"], "failed")
        self.assertEqual(t["attempts"], 2)
        self.assertEqual(t["error_code"], "MANIFEST_MISSING")
        self.assertEqual(t["error_class"], "backend")
        attempts = rt.store._read(lambda conn: [dict(r) for r in conn.execute("SELECT status, error_code, worker_pid FROM task_attempts ORDER BY attempt_no")])
        self.assertEqual([a["status"] for a in attempts], ["failed", "failed"])
        self.assertTrue(all(a["worker_pid"] for a in attempts))
        self.assertEqual(summary["attempts_failed"], 2)

    # ------------------------------------------------------------------ conflicts
    def test_runtime_concurrent_artifact_base_conflict(self):
        app = BarrierApp()
        cfg, rt = self.runtime(app=app, scheduler={"max_running": 2})
        self.submit(
            rt,
            {"dedup_key": "w1", "task_type": "echo", "role": "writer", "backend": "mock", "input": {"value": "one", "logical_key": "race:item"}},
            {"dedup_key": "w2", "task_type": "echo", "role": "writer", "backend": "mock", "input": {"value": "two", "logical_key": "race:item"}},
        )
        summary = rt.run()
        tasks = {t["dedup_key"]: t for t in rt.store.list_tasks()}
        statuses = sorted(t["status"] for t in tasks.values())
        self.assertEqual(statuses, ["failed", "succeeded"])
        loser = tasks["w1"] if tasks["w1"]["status"] == "failed" else tasks["w2"]
        self.assertEqual(loser["error_code"], "ARTIFACT_BASE_CONFLICT")
        self.assertEqual(loser["attempts"], 1)
        self.assertEqual(len(rt.store.list_versions("race:item")), 1)
        self.assertEqual(len(rt.store.list_heads()), 1)
        self.assertTrue(verify_runtime(cfg)["ok"])

    # ------------------------------------------------------------------ process isolation / timeout
    def test_process_workers_are_fresh_and_inherit_no_secret_environment(self):
        os.environ["APR_SECRET_SENTINEL"] = "must-not-leak"
        os.environ["APR_ALLOWED_VALUE"] = "allowed-123"
        try:
            cfg = make_config(
                self.tmp, application="tests.support:env_app",
                backends={"proc": {"type": "process"}}, default_backend="proc",
                python_paths=[str(REPO_ROOT)],
                scheduler={"max_running": 1, "lease_ms": 3000},
                runtime={"exit_when_idle": True, "idle_grace_ms": 100},
            )
            rt = Runtime(cfg)
            self.submit(rt, {"dedup_key": "env", "task_type": "env_check", "role": "worker", "backend": "proc", "input": {}})
            rt.run()
            t = rt.store.get_task_by_key(rt.workflow_id, "env")
            self.assertEqual(t["status"], "succeeded")
            payload = t["result"]
            self.assertIsNone(payload["secret"])
            self.assertEqual(payload["pid"] != os.getpid(), True)
            self.assertEqual(Path(payload["cwd"]).resolve(), Path(payload["workspace"]).resolve())
            self.assertNotEqual(Path(payload["cwd"]).resolve(), Path.cwd().resolve())
        finally:
            os.environ.pop("APR_SECRET_SENTINEL", None)
            os.environ.pop("APR_ALLOWED_VALUE", None)

    def test_timeout_terminates_worker_process_tree_and_exhausts_attempts(self):
        pid_file = self.tmp / "child_pids.txt"
        cfg, rt = self.runtime(
            backends={"proc": {"type": "process"}}, default_backend="proc",
            scheduler={"max_running": 1, "lease_ms": 5000, "heartbeat_interval_ms": 250},
            runtime={"cancel_grace_ms": 200},
        )
        self.submit(
            rt,
            {"dedup_key": "hang", "task_type": "echo", "role": "worker", "backend": "proc", "max_attempts": 2, "timeout_ms": 600, "input": {"mode": "spawn_hang", "pid_file": str(pid_file)}},
        )
        started = time.monotonic()
        summary = rt.run()
        elapsed = time.monotonic() - started
        t = rt.store.get_task_by_key(rt.workflow_id, "hang")
        self.assertEqual(t["status"], "failed")
        self.assertEqual(t["attempts"], 2)
        self.assertEqual(t["error_code"], "TASK_TIMEOUT")
        self.assertLess(elapsed, 6.0)
        attempts = rt.store._read(lambda conn: [dict(r) for r in conn.execute("SELECT status, error_class FROM task_attempts ORDER BY attempt_no")])
        self.assertEqual([a["status"] for a in attempts], ["timed_out", "timed_out"])
        child_pids = [int(x) for x in pid_file.read_text(encoding="utf-8").splitlines() if x.strip()]
        self.assertEqual(len(child_pids), 2)
        for pid in child_pids:
            self.assertFalse(psutil.pid_exists(pid), f"grandchild process {pid} survived timeout cancellation")

    # ------------------------------------------------------------------ database outage
    def test_runtime_survives_brief_database_write_lock(self):
        cfg, rt = self.runtime(
            scheduler={"max_running": 2, "lease_ms": 5000, "heartbeat_interval_ms": 400, "poll_interval_ms": 15},
            runtime={"db_busy_retry_ms": 120, "idle_grace_ms": 120},
        )
        self.submit(
            rt,
            {"dedup_key": "d1", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 1, "delay_ms": 260, "logical_key": "db:1"}},
            {"dedup_key": "d2", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": 2, "delay_ms": 280, "logical_key": "db:2"}},
        )
        holder = {"error": None}
        summary_box = {}

        def run_runtime():
            try:
                summary_box["summary"] = rt.run(max_seconds=8)
            except Exception as exc:
                holder["error"] = exc

        th = threading.Thread(target=run_runtime, daemon=True)
        th.start()
        self.assertTrue(wait_until(lambda: (rt.store.task_plan_counts()["by_status"].get("running", 0) or 0) >= 1, timeout=3.0))
        blocker = sqlite3.connect(str(cfg.db_path), timeout=5.0, isolation_level=None)
        blocker.execute("BEGIN IMMEDIATE")
        time.sleep(0.55)
        blocker.execute("ROLLBACK")
        blocker.close()
        th.join(timeout=8.0)
        self.assertFalse(th.is_alive(), "runtime did not finish after database lock was released")
        self.assertIsNone(holder["error"])
        tasks = rt.store.list_tasks()
        self.assertEqual([t["status"] for t in tasks], ["succeeded", "succeeded"])
        self.assertEqual([t["attempts"] for t in tasks], [1, 1])
        local_log = cfg.log_dir / "runtime-local.log"
        self.assertTrue(local_log.exists())
        self.assertIn("db_busy", local_log.read_text(encoding="utf-8"))

    # ------------------------------------------------------------------ crash before ingest / outbox
    def test_host_crash_before_ingest_recovers_exact_outbox_without_reexecution(self):
        cfg = make_config(
            self.tmp,
            backends={"proc": {"type": "process"}}, default_backend="proc",
            python_paths=[str(REPO_ROOT)],
            scheduler={"max_running": 1, "lease_ms": 450, "heartbeat_interval_ms": 100, "poll_interval_ms": 15},
            runtime={"exit_when_idle": True, "idle_grace_ms": 100, "db_busy_retry_ms": 500, "cancel_grace_ms": 300},
        )
        store = Store(cfg.db_path)
        store.apply_plan("echo-test", "echo-v1", [{
            "dedup_key": "crash-task", "task_type": "echo", "role": "worker", "backend": "proc",
            "input": {"value": "outbox", "logical_key": "outbox:result", "delay_ms": 40},
        }])
        crash = subprocess.run([sys.executable, str(REPO_ROOT / "tests" / "helpers" / "crash_host.py"), str(cfg.path)], capture_output=True, text=True, timeout=20)
        self.assertEqual(crash.returncode, 77, crash.stderr[-1000:])
        t0 = store.get_task_by_key("echo-test", "crash-task")
        self.assertEqual(t0["status"], "running")
        self.assertEqual(t0["attempts"], 1)
        attempt_id = t0["current_attempt_id"]
        self.assertTrue((cfg.work_dir / attempt_id / "result.json").is_file())
        time.sleep(0.6)
        recover = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "run", "--exit-when-idle"], capture_output=True, text=True, timeout=20)
        self.assertEqual(recover.returncode, 0, recover.stderr[-1000:])
        out = json.loads(recover.stdout)
        self.assertEqual(out["summary"]["recovered_from_outbox"], 1)
        self.assertEqual(out["summary"]["tasks_claimed"], 0)
        t1 = store.get_task_by_key("echo-test", "crash-task")
        self.assertEqual(t1["status"], "succeeded")
        self.assertEqual(t1["attempts"], 1)
        self.assertEqual(store.list_versions("outbox:result")[0]["version"], 1)
        self.assertEqual(len(store.list_events(kind="task.recovered_from_outbox")), 1)
        attempts = store._read(lambda conn: [dict(r) for r in conn.execute("SELECT status, attempt_no FROM task_attempts")])
        self.assertEqual([(a["attempt_no"], a["status"]) for a in attempts], [(1, "succeeded")])
        # A further host run is a no-op and cannot duplicate the version.
        again = subprocess.run([sys.executable, "-m", "apr", "--config", str(cfg.path), "run", "--exit-when-idle"], capture_output=True, text=True, timeout=20)
        self.assertEqual(again.returncode, 0, again.stderr[-500:])
        self.assertEqual(len(store.list_versions("outbox:result")), 1)
        self.assertTrue(verify_runtime(cfg)["ok"])


if __name__ == "__main__":
    unittest.main()
