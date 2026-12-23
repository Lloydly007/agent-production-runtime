"""Backend contract tests: mock/process/DSH-headless adapters and maintenance hooks."""
from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from tests.support import REPO_ROOT, make_config
from apr.backends import build_backends
from apr.backends.base import BackendCapabilities
from apr.backends.dsh_headless import DSHHeadlessBackend
from apr.backends.manifest import parse_manifest
from apr.backends.mock import MockBackend
from apr.backends.process import ProcessBackend
from apr.errors import ValidationError
from apr.metrics import build_report
from apr.runtime import Runtime
from apr.util import atomic_write_json


FAKE_DSH = str(REPO_ROOT / "tests" / "helpers" / "fake_dsh.py")


class BackendTests(unittest.TestCase):
    def setUp(self):
        self.tmp_obj = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmp_obj.name)

    def tearDown(self):
        self.tmp_obj.cleanup()

    def dsh_config(self, **overrides):
        spec = {"type": "dsh_headless", "command": ["__PYTHON__", FAKE_DSH]}
        spec.update(overrides)
        spec["command"] = [__import__("sys").executable if x == "__PYTHON__" else x for x in spec["command"]]
        kwargs = {
            "backends": {"dsh": spec},
            "default_backend": "dsh",
            "python_paths": [str(REPO_ROOT)],
            "scheduler": {"max_running": 2, "lease_ms": 4000, "heartbeat_interval_ms": 250, "poll_interval_ms": 15},
            "runtime": {"exit_when_idle": True, "idle_grace_ms": 100, "metrics_interval_ms": 25, "db_busy_retry_ms": 500},
        }
        return make_config(self.tmp, **kwargs)

    def submit(self, rt, *specs):
        return rt.store.apply_plan(rt.workflow_id, rt.app_config_version, list(specs))

    def test_capability_declarations_are_explicit(self):
        cfg = make_config(
            self.tmp,
            backends={"mock": {"type": "mock"}, "proc": {"type": "process"}, "dsh": {"type": "dsh_headless", "command": ["x"]}},
        )
        backends = build_backends(cfg)
        self.assertIsInstance(backends["mock"], MockBackend)
        self.assertIsInstance(backends["proc"], ProcessBackend)
        self.assertIsInstance(backends["dsh"], DSHHeadlessBackend)
        mc, pc, dc = backends["mock"].capabilities(), backends["proc"].capabilities(), backends["dsh"].capabilities()
        self.assertFalse(mc.fresh_process)
        self.assertTrue(pc.fresh_process)
        self.assertEqual(pc.reports_usage, "permitted")
        self.assertTrue(dc.fresh_process)
        self.assertEqual(dc.reports_usage, "unavailable")
        self.assertFalse(mc.tracks_inflight_model_calls)
        for cap in (mc, pc, dc):
            self.assertIsInstance(cap, BackendCapabilities)
            self.assertIn("tracks_inflight_model_calls", cap.to_dict())

    def test_manifest_parser_nonce_identity_and_usage(self):
        base = {
            "protocol_version": 1, "task_id": "t1", "attempt_id": "a1", "nonce": "secret",
            "ok": True, "result": {"x": 1}, "artifacts": [], "reviews": [],
            "usage": {"source": "reported", "input_tokens": 11, "output_tokens": 7, "model_calls": 1, "agent_starts": 1},
        }
        res = parse_manifest(base, task_id="t1", attempt_id="a1", expected_nonce="secret")
        self.assertTrue(res.ok)
        self.assertEqual(res.usage.input_tokens, 11)
        with self.assertRaises(ValidationError) as ctx:
            parse_manifest(base, task_id="t2", attempt_id="a1", expected_nonce="secret")
        self.assertEqual(ctx.exception.code, "MANIFEST_IDENTITY_MISMATCH")
        with self.assertRaises(ValidationError) as ctx2:
            parse_manifest(base, task_id="t1", attempt_id="a1", expected_nonce="wrong")
        self.assertEqual(ctx2.exception.code, "MANIFEST_NONCE_MISMATCH")
        bad_usage = dict(base, usage={"source": "made-up"})
        with self.assertRaises(ValidationError):
            parse_manifest(bad_usage, task_id="t1", attempt_id="a1", expected_nonce="secret")

    def test_dsh_adapter_fake_cli_success_env_isolation_and_honest_usage(self):
        import os

        os.environ["APR_SECRET_SENTINEL"] = "must-not-leak-to-cli"
        try:
            cfg = self.dsh_config()
            rt = Runtime(cfg)
            self.submit(rt, {"dedup_key": "fake", "task_type": "echo", "role": "worker", "backend": "dsh", "max_attempts": 1, "input": {"value": "dsh-value", "logical_key": "fake:output", "fake_mode": "ok"}})
            summary = rt.run()
            self.assertEqual(summary["tasks_succeeded"], 1)
            task = rt.store.get_task_by_key(rt.workflow_id, "fake")
            self.assertEqual(task["status"], "succeeded")
            self.assertEqual(task["result"], {"fake": True})
            version = rt.store.list_versions("fake:output")[0]
            blob = json.loads(rt.artifacts.read_bytes(version["digest"]).decode("utf-8"))
            self.assertEqual(blob["value"], "dsh-value")
            self.assertIsNone(blob["secret"])
            self.assertEqual(Path(blob["cwd"]).resolve(), (cfg.work_dir / task["current_attempt_id"]).resolve())
            # Even though the fake agent claimed 999999 tokens, the adapter records
            # unavailable usage because it cannot trust/parse CLI token accounting.
            usage = rt.store.list_usage()
            self.assertEqual(len(usage), 1)
            self.assertEqual(usage[0]["source"], "unavailable")
            self.assertIsNone(usage[0]["input_tokens"])
            report = build_report(cfg)
            self.assertEqual(report["usage"]["reported"]["rows"], 0)
            self.assertEqual(report["usage"]["unavailable"]["rows"], 1)
            attempt = rt.store._read(lambda conn: dict(conn.execute("SELECT diagnostics_json FROM task_attempts").fetchone()))
            diag = json.loads(attempt["diagnostics_json"])
            self.assertEqual(diag["session_id"], "fake-session-1")
        finally:
            os.environ.pop("APR_SECRET_SENTINEL", None)

    def test_dsh_adapter_rejects_wrong_nonce_and_missing_manifest(self):
        cfg = self.dsh_config()
        rt = Runtime(cfg)
        self.submit(
            rt,
            {"dedup_key": "nonce", "task_type": "echo", "role": "worker", "backend": "dsh", "max_attempts": 1, "input": {"logical_key": "fake:nonce", "fake_mode": "wrong_nonce"}},
            {"dedup_key": "missing", "task_type": "echo", "role": "worker", "backend": "dsh", "max_attempts": 1, "input": {"logical_key": "fake:missing", "fake_mode": "no_output"}},
        )
        rt.run()
        tasks = {t["dedup_key"]: t for t in rt.store.list_tasks()}
        self.assertEqual(tasks["nonce"]["status"], "failed")
        self.assertEqual(tasks["nonce"]["error_code"], "MANIFEST_NONCE_MISMATCH")
        self.assertEqual(tasks["nonce"]["error_class"], "contract")
        self.assertEqual(tasks["missing"]["status"], "failed")
        self.assertEqual(tasks["missing"]["error_code"], "AGENT_OUTPUT_MISSING")
        self.assertEqual(tasks["missing"]["error_class"], "backend")
        self.assertEqual(tasks["nonce"]["attempts"], 1)
        self.assertEqual(tasks["missing"]["attempts"], 1)
        self.assertEqual(rt.store.list_heads(), [])

    def test_dsh_adapter_stdin_prompt_delivery(self):
        cfg = self.dsh_config(prompt_mode="stdin")
        rt = Runtime(cfg)
        self.submit(rt, {"dedup_key": "stdin", "task_type": "echo", "role": "worker", "backend": "dsh", "max_attempts": 1, "input": {"value": "piped", "logical_key": "fake:stdin", "fake_mode": "ok"}})
        rt.run()
        task = rt.store.get_task_by_key(rt.workflow_id, "stdin")
        self.assertEqual(task["status"], "succeeded")
        version = rt.store.list_versions("fake:stdin")[0]
        blob = json.loads(rt.artifacts.read_bytes(version["digest"]).decode("utf-8"))
        self.assertGreater(blob["fake_prompt_chars"], 0)

    def test_dsh_maintenance_archives_cache_only_when_called(self):
        cache = self.tmp / "cache"
        archive = self.tmp / "archive"
        cache.mkdir()
        (cache / "one.json").write_text("1", encoding="utf-8")
        (cache / "nested").mkdir()
        (cache / "nested" / "two.json").write_text("22", encoding="utf-8")
        cfg = self.dsh_config(maintenance={"cache_dir": str(cache), "archive_dir": str(archive)})
        backend = build_backends(cfg)["dsh"]

        class Ctx:
            def now_ms(self):
                return 1_900_000_000_000

        self.assertEqual(backend.capabilities().maintenance_hook, True)
        res = backend.maintenance(Ctx())
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["moved_entries"], 2)
        self.assertEqual(list(cache.iterdir()), [])
        archived = list(archive.rglob("one.json"))
        self.assertEqual(len(archived), 1)
        self.assertEqual(len(list(archive.rglob("two.json"))), 1)
        # Path containment: archive_dir inside cache_dir is refused.
        bad_cfg = self.dsh_config(maintenance={"cache_dir": str(cache), "archive_dir": str(cache / "arch")})
        bad_backend = build_backends(bad_cfg)["dsh"]
        with self.assertRaises(ValidationError):
            bad_backend.maintenance(Ctx())


if __name__ == "__main__":
    unittest.main()
