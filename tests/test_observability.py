"""Observability: separate concurrency measures and model-call in-flight signals."""
from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from tests.support import REPO_ROOT, make_config
from apr.backends.base import BackendCapabilities
from apr.backends.mock import MockBackend
from apr.metrics import build_report
from apr.runtime import Runtime


class ModelInstrumentedBackend(MockBackend):
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            fresh_process=False,
            reports_usage="permitted",
            cancellable=True,
            structured_output="in_process",
            maintenance_hook=False,
            tracks_inflight_model_calls=True,
        )

    def execute(self, request, app, control):
        control.model_call_started()
        try:
            time.sleep(float(request.input.get("model_call_ms", 0)) / 1000.0)
            return super().execute(request, app, control)
        finally:
            control.model_call_ended()


class ObservabilityTests(unittest.TestCase):
    def test_inflight_model_calls_and_worker_counts_are_measured_separately(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = make_config(
                td,
                application="tests.support:echo_app",
                backends={"mock": {"type": "mock"}}, default_backend="mock",
                python_paths=[str(REPO_ROOT)],
                scheduler={"max_running": 5, "lease_ms": 3000, "heartbeat_interval_ms": 250, "poll_interval_ms": 10},
                runtime={"exit_when_idle": True, "idle_grace_ms": 100, "metrics_interval_ms": 15, "db_busy_retry_ms": 500},
            )
            rt = Runtime(cfg, backends={"mock": ModelInstrumentedBackend("mock", {})})
            specs = [
                {"dedup_key": f"m{i}", "task_type": "echo", "role": "worker", "backend": "mock", "input": {"value": i, "logical_key": f"obs:{i}", "model_call_ms": 260}}
                for i in range(2)
            ]
            rt.store.apply_plan(rt.workflow_id, rt.app_config_version, specs)
            summary = rt.run()
            self.assertEqual(summary["tasks_succeeded"], 2)
            report = build_report(cfg)
            conc = report["concurrency"]
            self.assertEqual(conc["configured_max_running"], 5)
            self.assertEqual(conc["max_active_workers"], 2)
            self.assertEqual(conc["max_db_running"], 2)
            self.assertEqual(conc["max_inflight_model_calls"], 2)
            self.assertTrue(conc["inflight_model_calls_observable"])
            self.assertLess(conc["max_active_workers"], conc["configured_max_running"])
            self.assertGreaterEqual(conc["samples"], 3)


if __name__ == "__main__":
    unittest.main()
