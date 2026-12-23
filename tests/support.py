"""Shared test helpers and a minimal echo application."""
from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
for p in (str(SRC), str(ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

from apr.application import Application
from apr.config import load_config
from apr.model import Usage, ValidationOutcome


REPO_ROOT = ROOT


class EchoApp(Application):
    name = "echo-test"
    config_version = "echo-v1"

    def plan(self, ctx):
        return None

    def execute(self, ctx):
        delay_ms = int(ctx.input.get("delay_ms", 0))
        if delay_ms:
            ctx.sleep(delay_ms / 1000.0)
        mode = ctx.input.get("mode")
        if mode == "worker_crash":
            os._exit(9)
        if mode == "worker_hang":
            ctx.sleep(30)
        if mode == "spawn_hang":
            import subprocess

            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            pid_file = ctx.input.get("pid_file")
            if pid_file:
                with open(pid_file, "a", encoding="utf-8") as f:
                    f.write(f"{child.pid}\n")
            ctx.sleep(30)
        if mode == "memory_hog":
            mb = int(ctx.input.get("allocate_mb", 160))
            buf = bytearray(mb * 1024 * 1024)
            for i in range(0, len(buf), 4096):
                buf[i] = 1
            ctx.sleep(int(ctx.input.get("delay_ms", 300)) / 1000.0)
            del buf
        if mode == "fail":
            ctx.set_usage(Usage.reported(input_tokens=3, output_tokens=4, cache_read_tokens=0, model_calls=1, agent_starts=1))
            ctx.fail(str(ctx.input.get("error_code") or "EXPECTED_FAILURE"), "injected failure", error_class=str(ctx.input.get("error_class") or "transient"), retryable=ctx.input.get("retryable"))
        payload = {"value": ctx.input.get("value"), "attempt": ctx.input.get("marker", "x")}
        ctx.set_result({"echo": payload, "input_count": len(ctx.inputs)})
        if ctx.input.get("emit_artifact", True):
            ctx.write_artifact(
                str(ctx.input.get("logical_key") or "echo:out"),
                payload,
                kind="echo",
                schema_version="echo/v1",
                base_version_id=ctx.input.get("base_version_id"),
                metadata={"tag": ctx.input.get("tag", "default")},
            )
        if ctx.input.get("emit_json", False):
            ctx.write_artifact(
                str(ctx.input.get("aux_key") or "echo:aux"),
                {"aux": True},
                kind="aux",
                schema_version="aux/v1",
            )
        ctx.set_usage(
            Usage.reported(
                input_tokens=int(ctx.input.get("input_tokens", 10)),
                output_tokens=int(ctx.input.get("output_tokens", 20)),
                cache_read_tokens=int(ctx.input.get("cache_read_tokens", 5)),
                model_calls=int(ctx.input.get("model_calls", 1)),
                agent_starts=1,
            )
        )

    def validate(self, ctx, task, result, staged):
        if task["input"].get("reject_validation"):
            return ValidationOutcome.rejected("injected validation rejection")
        return ValidationOutcome.passed()

    def policy_for(self, artifact):
        from apr.model import GateRequirement, QualityPolicy

        return QualityPolicy("echo-policy", "v1", (GateRequirement("echo-check", "echo-check/v1", "pass", True),))


def echo_app(config):
    return EchoApp(config)


def write_config(
    base_dir: str | Path,
    *,
    application: str = "tests.support:echo_app",
    app_config: dict | None = None,
    backends: dict | None = None,
    default_backend: str = "mock",
    scheduler: dict | None = None,
    runtime: dict | None = None,
    supervisor: dict | None = None,
    budgets: dict | None = None,
    python_paths: list[str] | None = None,
    runtime_dir: str = "runtime",
    name: str = "config.json",
) -> Path:
    base = Path(base_dir)
    base.mkdir(parents=True, exist_ok=True)
    cfg = {
        "runtime_dir": runtime_dir,
        "application": application,
        "application_config": app_config or {},
        "backends": backends or {"mock": {"type": "mock"}},
        "default_backend": default_backend,
        "python_paths": python_paths if python_paths is not None else [str(REPO_ROOT)],
        "scheduler": scheduler or {},
        "runtime": runtime or {},
        "supervisor": supervisor or {},
        "budgets": budgets or {},
    }
    p = base / name
    p.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    return p


def make_config(tmpdir: str | Path, **kwargs):
    p = write_config(tmpdir, **kwargs)
    return load_config(p)


def wait_until(predicate, timeout: float = 8.0, interval: float = 0.02):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class EnvApp(Application):
    name = "env-test"
    config_version = "env-v1"

    def execute(self, ctx):
        ctx.set_result({
            "secret": os.environ.get("APR_SECRET_SENTINEL"),
            "allowed": os.environ.get("APR_ALLOWED_VALUE"),
            "cwd": os.getcwd(),
            "pid": os.getpid(),
            "workspace": str(ctx.workspace),
        })
        ctx.set_usage(Usage.estimated(input_tokens=1, output_tokens=1, model_calls=0, agent_starts=1))


class SlowScriptedApp(EchoApp):
    name = "slow-scripted"
    config_version = "slow-v1"

    def __init__(self, config=None):
        super().__init__(config)
        self.scripted = list(self.config.get("tasks") or [])
        self.fail_plan = bool(self.config.get("fail_plan", False))
        self.maint_marker = self.config.get("maintenance_marker")

    def plan(self, ctx):
        if self.fail_plan:
            raise RuntimeError("injected planning failure")
        allowed = {
            "dedup_key", "task_type", "role", "backend", "priority", "depends_on", "input_artifacts",
            "max_attempts", "timeout_ms", "budget_key", "estimated_tokens", "is_rework", "input", "name",
        }
        for spec in self.scripted:
            p = {k: v for k, v in dict(spec).items() if k in allowed}
            p.setdefault("task_type", "echo")
            p.setdefault("role", "worker")
            p.setdefault("input", {"value": p["dedup_key"], "logical_key": f"slow:{p['dedup_key']}"})
            if "dedup_key" not in p:
                raise ValueError("scripted task requires dedup_key")
            ctx.propose_task(**p)

    def maintenance(self, ctx):
        if not self.maint_marker:
            return {"marker": None}
        phase = None
        try:
            state_file = ctx.runtime_dir / "state" / "supervisor.json"
            if state_file.is_file():
                phase = json.loads(state_file.read_text(encoding="utf-8")).get("phase")
        except Exception:
            phase = "unknown"
        with open(self.maint_marker, "a", encoding="utf-8") as f:
            f.write(json.dumps({"epoch": ctx.epoch, "ts_ms": ctx.now_ms(), "phase": phase, "pid": os.getpid()}) + "\n")
        return {"marker": self.maint_marker, "phase": phase}


def env_app(config):
    return EnvApp(config)


def slow_app(config):
    return SlowScriptedApp(config)
