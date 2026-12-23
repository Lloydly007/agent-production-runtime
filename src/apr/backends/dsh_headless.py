"""Adapter for a DSH-headless-style CLI agent runtime.

This adapter makes no assumption that DSH credentials are available. It inherits
only allowlisted environment variables and optional isolated runtime home paths
explicitly configured by the operator. It never copies tokens or session files.
"""
from __future__ import annotations

import hmac
import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

from ..errors import ValidationError
from ..model import RawExecutionResult, Usage
from ..proc import minimal_env, popen_kwargs_new_group, terminate_process_tree
from ..util import atomic_write_json, atomic_write_text
from .base import Backend, BackendCapabilities, ExecutionRequest, RunControl
from .manifest import failure_result, load_manifest_file


def _tail(path: Path, limit: int = 2000) -> str:
    try:
        return path.read_bytes()[-limit:].decode("utf-8", errors="replace")
    except OSError:
        return ""


class DSHHeadlessBackend(Backend):
    type = "dsh_headless"

    def capabilities(self) -> BackendCapabilities:
        maint = isinstance(self.spec.get("maintenance"), dict)
        return BackendCapabilities(
            fresh_process=True,
            reports_usage="unavailable",
            cancellable=True,
            structured_output="workspace_result_json_or_final_json",
            maintenance_hook=maint,
        )

    def _resolve(self, value: str | None) -> Path | None:
        if not value:
            return None
        p = Path(value)
        return p if p.is_absolute() else (self.config_dir or Path.cwd()) / p

    def _build_command(self, prompt: str) -> tuple[list[str], str]:
        spec = self.spec
        if spec.get("command"):
            cmd = [str(x) for x in spec["command"]]
            cmd += [str(x) for x in (spec.get("extra_args") or [])]
        else:
            exe = spec.get("executable")
            cli = spec.get("cli_path")
            if not exe or not cli:
                raise ValidationError("BACKEND_CONFIG", "dsh_headless requires either command[] or executable + cli_path")
            cmd = [str(exe)]
            if spec.get("expose_internals", True):
                cmd.append("--expose-internals")
            cmd += [str(cli), "--profile", str(spec.get("profile") or "headless"), "--json"]
            if spec.get("permission_mode"):
                cmd += ["--permission-mode", str(spec["permission_mode"])]
            if spec.get("approval_policy"):
                cmd += ["--approval-policy", str(spec["approval_policy"])]
            cmd += [str(x) for x in (spec.get("extra_args") or [])]
        prompt_mode = str(spec.get("prompt_mode") or "argv")
        if prompt_mode not in ("argv", "stdin"):
            raise ValidationError("BACKEND_CONFIG", "prompt_mode must be argv or stdin")
        if prompt_mode == "argv":
            cmd.append(prompt)
        return cmd, prompt_mode

    def _build_env(self) -> dict[str, str]:
        spec = self.spec
        extra: dict[str, str] = {}
        if spec.get("executable") and not spec.get("command"):
            extra["ELECTRON_RUN_AS_NODE"] = "1"
            extra["DSH_TELEMETRY_DISABLED"] = "1"
        home = self._resolve(spec.get("runtime_home"))
        if home:
            extra["HOME"] = str(home)
            extra["USERPROFILE"] = str(home)
        dsh_home = self._resolve(spec.get("dsh_home"))
        if dsh_home:
            extra["DSH_HOME"] = str(dsh_home)
        for key, val in (spec.get("env") or {}).items():
            if not isinstance(key, str) or not isinstance(val, (str, int, float)):
                raise ValidationError("BACKEND_CONFIG", "env entries must be string keys and scalar values")
            extra[key] = str(val)
        return minimal_env(
            passthrough=spec.get("env_passthrough"),
            extra_allow_security_names=bool(spec.get("allow_secret_env_passthrough", False)),
            extra=extra,
        )

    def execute(self, request: ExecutionRequest, app, control: RunControl) -> RawExecutionResult:
        ws = request.workspace
        req_dict = request.as_dict()
        atomic_write_json(ws / "request.json", req_dict, indent=None)
        prompt = app.build_prompt(req_dict, request.input_artifacts, str(ws))
        atomic_write_text(ws / "prompt.txt", prompt)
        try:
            cmd, prompt_mode = self._build_command(prompt)
            env = self._build_env()
        except Exception as exc:
            return failure_result("BACKEND_CONFIG_ERROR", f"{type(exc).__name__}: {exc}", error_class="permanent", retryable=False)
        stdout_path = ws / "stdout.log"
        stderr_path = ws / "stderr.log"
        proc = None
        try:
            with open(stdout_path, "wb") as out_f, open(stderr_path, "wb") as err_f:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(ws),
                    env=env,
                    stdin=subprocess.PIPE if prompt_mode == "stdin" else subprocess.DEVNULL,
                    stdout=out_f,
                    stderr=err_f,
                    **popen_kwargs_new_group(),
                )
                control.set_pid(proc.pid)
                if prompt_mode == "stdin":
                    try:
                        assert proc.stdin is not None
                        proc.stdin.write(prompt.encode("utf-8"))
                        proc.stdin.close()
                    except (BrokenPipeError, OSError):
                        pass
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
            return failure_result("BACKEND_LAUNCH_FAILED", f"{type(exc).__name__}: {exc}", error_class="backend", retryable=True)
        finally:
            if proc is not None and proc.poll() is None:
                terminate_process_tree(proc.pid, grace_seconds=0.1, force=True)

        session_id = self._extract_session(stdout_path)
        diagnostics = {
            "worker_pid": proc.pid,
            "worker_exit_code": rc,
            "session_id": session_id,
            "stdout_tail": _tail(stdout_path, 1000),
            "stderr_tail": _tail(stderr_path, 2000),
        }
        if control.cancel_event.is_set():
            return failure_result("WORKER_CANCELLED", control.reason or "worker cancelled", error_class="cancelled", retryable=True, diagnostics=diagnostics)
        manifest_path = ws / "result.json"
        if manifest_path.is_file():
            try:
                parsed = load_manifest_file(ws, task_id=request.task_id, attempt_id=request.attempt_id, expected_nonce=request.result_nonce)
            except ValidationError as exc:
                return failure_result(exc.code, exc.message, error_class="contract", retryable=False, diagnostics=diagnostics)
            if not parsed.ok:
                parsed.diagnostics = {**(parsed.diagnostics or {}), **diagnostics}
                return parsed
            if rc != 0:
                return failure_result("CLI_EXIT_NONZERO", f"agent CLI exited with code {rc} despite a success manifest", error_class="backend", retryable=True, diagnostics=diagnostics)
            parsed.usage = Usage.unavailable()
            parsed.session_id = session_id
            parsed.diagnostics = {**(parsed.diagnostics or {}), **diagnostics}
            return parsed
        # Fallback: accept a final JSON object in the CLI final event when no artifact was written.
        cli_error = self._extract_cli_error(stdout_path)
        if cli_error:
            code = str(cli_error.get("code") or "CLI_TURN_ERROR")
            message = str(cli_error.get("message") or code)
            auth_error = code in ("MISSING_CREDENTIAL", "INVALID_CREDENTIAL", "AUTH_FAILED", "UNAUTHORIZED")
            return failure_result(
                code, message,
                error_class="permanent" if auth_error else "backend",
                retryable=False if auth_error else True,
                diagnostics=diagnostics,
            )
        final_text = self._extract_final_text(stdout_path)
        if rc == 0 and final_text:
            text = final_text.strip()
            try:
                obj = json.loads(text)
                if isinstance(obj, dict) and "task_id" in obj and "attempt_id" in obj and "nonce" in obj:
                    if obj.get("task_id") != request.task_id or obj.get("attempt_id") != request.attempt_id or not hmac.compare_digest(str(obj.get("nonce")), request.result_nonce):
                        return failure_result("FINAL_IDENTITY_MISMATCH", "final JSON does not match the leased attempt/nonce", error_class="contract", retryable=False, diagnostics=diagnostics)
                    wrapped = {
                        "protocol_version": 1, "task_id": request.task_id, "attempt_id": request.attempt_id,
                        "nonce": request.result_nonce, "ok": bool(obj.get("ok", True)), "result": obj.get("result") if isinstance(obj.get("result"), dict) else {},
                        "usage": {"source": "unavailable"}, "artifacts": obj.get("artifacts") or [], "reviews": obj.get("reviews") or [],
                    }
                    if isinstance(obj.get("error"), dict):
                        wrapped["error"] = obj["error"]
                    from .manifest import parse_manifest
                    parsed = parse_manifest(wrapped, task_id=request.task_id, attempt_id=request.attempt_id, expected_nonce=request.result_nonce)
                    parsed.usage = Usage.unavailable()
                    parsed.session_id = session_id
                    parsed.diagnostics = {**(parsed.diagnostics or {}), **diagnostics}
                    return parsed
            except Exception:
                pass
        return failure_result(
            "AGENT_OUTPUT_MISSING",
            "agent CLI exited without a valid result.json or structured final JSON" + (f" (exit code {rc})" if rc != 0 else ""),
            error_class="backend",
            retryable=True,
            diagnostics=diagnostics,
        )

    @staticmethod
    def _events(stdout_path: Path) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        try:
            for line in stdout_path.read_text(encoding="utf-8", errors="replace").splitlines():
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        events.append(obj)
                except Exception:
                    continue
        except OSError:
            pass
        return events

    def _extract_session(self, stdout_path: Path) -> str | None:
        for ev in self._events(stdout_path):
            if ev.get("type") == "session" and isinstance(ev.get("sessionId"), str):
                return ev["sessionId"]
        return None

    def _extract_final_text(self, stdout_path: Path) -> str | None:
        for ev in reversed(self._events(stdout_path)):
            if ev.get("type") == "final" and isinstance(ev.get("text"), str):
                return ev["text"]
        return None

    def _extract_cli_error(self, stdout_path: Path) -> dict[str, Any] | None:
        for ev in reversed(self._events(stdout_path)):
            reason = ev.get("reason")
            if isinstance(reason, dict) and reason.get("kind") == "error":
                err = reason.get("error")
                if isinstance(err, dict):
                    return err
                if isinstance(err, str):
                    return {"message": err}
            if ev.get("type") == "error" and isinstance(ev.get("message"), str):
                return {"message": ev["message"]}
        return None

    def maintenance(self, ctx) -> dict[str, Any]:
        """Archive backend-specific cache only while no runtime host is active."""
        spec = self.spec.get("maintenance")
        if not isinstance(spec, dict):
            return {"hook": f"{self.name}.maintenance", "status": "noop"}
        src = self._resolve(spec.get("cache_dir"))
        archive_root = self._resolve(spec.get("archive_dir"))
        if src is None or archive_root is None:
            return {"hook": f"{self.name}.maintenance", "status": "misconfigured", "reason": "cache_dir and archive_dir are required"}
        if not src.exists():
            return {"hook": f"{self.name}.maintenance", "status": "skipped", "reason": "cache_dir does not exist"}
        src_res = src.resolve()
        archive_res = archive_root.resolve()
        if archive_res == src_res or src_res in archive_res.parents:
            raise ValidationError("MAINTENANCE_PATH", "archive_dir must not be inside cache_dir")
        dest = archive_res / str(ctx.now_ms())
        dest.mkdir(parents=True, exist_ok=True)
        moved = 0
        bytes_moved = 0
        entries = 0
        for child in list(src_res.iterdir()):
            target = dest / child.name
            if target.exists():
                target = dest / (child.name + "." + str(time.time_ns()))
            size = 0
            if child.is_file():
                size = child.stat().st_size
            elif child.is_dir():
                size = sum(p.stat().st_size for p in child.rglob("*") if p.is_file())
            shutil.move(str(child), str(target))
            moved += 1
            bytes_moved += size
            entries += 1
        return {"hook": f"{self.name}.maintenance", "status": "ok", "moved_entries": moved, "bytes": bytes_moved, "archive_path": str(dest)}
