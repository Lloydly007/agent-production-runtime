"""Isolated local subprocess backend: one fresh Python worker process per attempt."""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

from ..errors import ValidationError
from ..model import RawExecutionResult
from ..proc import minimal_env, popen_kwargs_new_group, terminate_process_tree
from ..util import atomic_write_json
from .base import Backend, BackendCapabilities, ExecutionRequest, RunControl
from .manifest import failure_result, load_manifest_file


def _tail(path: Path, limit: int = 2000) -> str:
    try:
        data = path.read_bytes()
        return data[-limit:].decode("utf-8", errors="replace")
    except OSError:
        return ""


class ProcessBackend(Backend):
    type = "process"

    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(fresh_process=True, reports_usage="permitted", cancellable=True, structured_output="manifest", maintenance_hook=False)

    def _python_paths(self, request: ExecutionRequest) -> list[str]:
        package_src = str(Path(__file__).resolve().parents[2])
        paths = [package_src]
        for p in list(request.python_paths) + list(self.spec.get("python_paths") or []):
            if p and p not in paths:
                paths.append(str(p))
        return paths

    def execute(self, request: ExecutionRequest, app, control: RunControl) -> RawExecutionResult:
        ws = request.workspace
        req_path = ws / "request.json"
        atomic_write_json(req_path, request.as_dict(), indent=None)
        stdout_path = ws / "stdout.log"
        stderr_path = ws / "stderr.log"
        env = minimal_env(
            passthrough=self.spec.get("env_passthrough"),
            extra_allow_security_names=bool(self.spec.get("allow_secret_env_passthrough", False)),
            extra={
                "PYTHONPATH": os.pathsep.join(self._python_paths(request)),
                "PYTHONNOUSERSITE": "1",
                "APR_ATTEMPT_ID": request.attempt_id,
            },
        )
        python_exec = str(self.spec.get("python") or sys.executable)
        proc = None
        try:
            with open(stdout_path, "wb") as out_f, open(stderr_path, "wb") as err_f:
                cmd = [python_exec, "-m", "apr.worker_process", "--request", str(req_path)]
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(ws),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=out_f,
                    stderr=err_f,
                    **popen_kwargs_new_group(),
                )
                control.set_pid(proc.pid)
                cancel_sent = False
                while proc.poll() is None:
                    if control.cancel_event.is_set() and not cancel_sent:
                        cancel_sent = True
                        terminate_process_tree(proc.pid, grace_seconds=min(0.3, control.grace_seconds), force=False)
                    time.sleep(0.02)
                rc = proc.wait()
        except Exception as exc:
            if proc is not None and proc.poll() is None:
                terminate_process_tree(proc.pid, grace_seconds=0.1, force=True)
            return failure_result("WORKER_LAUNCH_FAILED", f"{type(exc).__name__}: {exc}", diagnostics={"stderr_path": str(stderr_path)})
        finally:
            if proc is not None and proc.poll() is None:
                terminate_process_tree(proc.pid, grace_seconds=0.1, force=True)
        diagnostics = {"worker_pid": proc.pid, "worker_exit_code": rc, "stdout_tail": _tail(stdout_path, 500), "stderr_tail": _tail(stderr_path, 2000)}
        if control.cancel_event.is_set():
            return failure_result("WORKER_CANCELLED", control.reason or "worker cancelled", error_class="cancelled", retryable=True, diagnostics=diagnostics)
        try:
            parsed = load_manifest_file(ws, task_id=request.task_id, attempt_id=request.attempt_id, expected_nonce=request.result_nonce)
        except ValidationError as exc:
            return failure_result(exc.code, exc.message, error_class="backend", retryable=True, diagnostics=diagnostics)
        except Exception as exc:
            return failure_result("MANIFEST_PARSE_ERROR", f"{type(exc).__name__}: {exc}", error_class="backend", retryable=True, diagnostics=diagnostics)
        parsed.diagnostics = {**(parsed.diagnostics or {}), **diagnostics}
        if not parsed.ok:
            return parsed
        if rc != 0:
            return failure_result("WORKER_EXIT_NONZERO", f"worker exited with code {rc} despite a success manifest", error_class="backend", retryable=True, diagnostics=diagnostics)
        return parsed
