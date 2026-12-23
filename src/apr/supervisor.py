"""External process-lifecycle supervisor for bounded APR runtime hosts."""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any

from . import __version__
from .artifacts import ArtifactStore
from .backends import build_backends
from .config import ResolvedConfig, load_application, load_config
from .errors import AprError, ControllerLockError
from .locking import FileLock
from .proc import free_disk_mb, minimal_env, popen_kwargs_new_group, terminate_process_tree, tree_rss_mb
from .store import Store
from .util import atomic_write_json, now_ms, read_json


class MaintenanceContext:
    def __init__(self, runtime_dir: Path, epoch: int, supervisor_pid: int):
        self.runtime_dir = runtime_dir
        self.epoch = int(epoch)
        self.supervisor_pid = int(supervisor_pid)
        self._now = now_ms()

    def now_ms(self) -> int:
        return self._now


class Supervisor:
    def __init__(self, cfg_or_path: ResolvedConfig | str | Path, *, label: str = "production"):
        self.cfg: ResolvedConfig = cfg_or_path if isinstance(cfg_or_path, ResolvedConfig) else load_config(cfg_or_path)
        self.label = label
        self.cfg.state_dir.mkdir(parents=True, exist_ok=True)
        self.cfg.log_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.cfg.state_dir / "supervisor.json"
        self.event_path = self.cfg.log_dir / "supervisor-events.jsonl"
        self.drain_path = self.cfg.state_dir / "host_drain.json"
        self.stop_path = self.cfg.state_dir / "stop.request"
        self.heartbeat_path = self.cfg.state_dir / "host-heartbeat.json"
        self.host_state_path = self.cfg.state_dir / "host.json"
        self.lock: FileLock | None = None
        self.store: Store | None = None
        self.app = load_application(self.cfg)
        self.backends = build_backends(self.cfg)
        self.state: dict[str, Any] = {}
        self._stop_signal = False
        self._epoch = 0

    # ------------------------------------------------------------------ logging/state
    def _event(self, kind: str, **data: Any) -> None:
        rec = {
            "ts_ms": now_ms(),
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z",
            "kind": kind,
            "supervisor_pid": os.getpid(),
            "epoch": self._epoch,
            **data,
        }
        try:
            with open(self.event_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")
                f.flush()
                os.fsync(f.fileno())
        except OSError:
            pass

    def _save_state(self) -> None:
        self.state["updated_at_ms"] = now_ms()
        self.state["supervisor_pid"] = os.getpid()
        self.state["config_hash"] = self.cfg.config_hash
        self.state["epoch"] = self._epoch
        try:
            atomic_write_json(self.state_path, self.state, indent=None)
        except OSError:
            pass

    def _set_phase(self, phase: str, **extra: Any) -> None:
        self.state["phase"] = phase
        self.state.update(extra)
        self._save_state()

    def _stop_requested(self) -> bool:
        return self.stop_path.exists()

    def _request_host_drain(self, reason: str) -> None:
        payload = {"drain": True, "reason": reason, "epoch": self._epoch, "requested_at_ms": now_ms()}
        try:
            atomic_write_json(self.drain_path, payload, indent=None)
        except OSError:
            pass
        self._event("drain_requested", reason=reason)

    def _install_signals(self):
        previous = {}

        def handler(signum, frame):
            self._stop_signal = True
            self._event("supervisor_signal", signal=int(signum))

        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            sig = getattr(signal, name, None)
            if sig is None:
                continue
            try:
                previous[sig] = signal.getsignal(sig)
                signal.signal(sig, handler)
            except (ValueError, OSError):
                pass
        return previous

    @staticmethod
    def _restore_signals(previous) -> None:
        for sig, fn in previous.items():
            try:
                signal.signal(sig, fn)
            except (ValueError, OSError):
                pass

    # ------------------------------------------------------------------ public run
    def run(self, *, max_epochs: int | None = None, max_seconds: float | None = None) -> dict[str, Any]:
        self.lock = FileLock(self.cfg.state_dir / "controller.lock", "controller").acquire(
            {"pid": os.getpid(), "role": "supervisor", "started_at_ms": now_ms(), "label": self.label}
        )
        previous = self._install_signals()
        try:
            self.store = Store(self.cfg.db_path, busy_timeout_ms=150, busy_retry_ms=self.cfg.runtime.db_busy_retry_ms)
            self._prepare_files()
            started_wall = now_ms()
            started_mono = time.monotonic()
            self.state = {
                "version": 1,
                "phase": "STARTING",
                "label": self.label,
                "supervisor_pid": os.getpid(),
                "supervisor_version": __version__,
                "started_at_ms": started_wall,
                "config_hash": self.cfg.config_hash,
                "consecutive_failures": 0,
                "epochs_started": 0,
                "epochs_completed": 0,
                "last_epoch": None,
                "last_maintenance": None,
                "reason": None,
            }
            self._set_phase("STARTING")
            self._event("supervisor_started", label=self.label, max_epochs=max_epochs, pid=os.getpid())
            if max_epochs is None:
                max_epochs = self.cfg.supervisor.max_epochs
            failures = 0
            finish_reason = "stopped"
            while True:
                if self._stop_signal:
                    finish_reason = "signal"
                    break
                if self._stop_requested():
                    finish_reason = "stop_requested"
                    break
                if max_epochs is not None and self._epoch >= max_epochs:
                    finish_reason = "max_epochs"
                    break
                if max_seconds is not None and time.monotonic() - started_mono >= max_seconds:
                    finish_reason = "max_seconds"
                    break
                pause = self.store.is_paused()
                if pause is not None:
                    self._set_phase("PAUSED", pause=pause, last_reason="paused")
                    self._sleep_interruptible(0.1)
                    continue
                disk_free = free_disk_mb(self.cfg.runtime_dir)
                if disk_free < self.cfg.supervisor.min_free_disk_mb:
                    self._safe_pause("supervisor_disk_guard", {"free_disk_mb": disk_free, "threshold_mb": self.cfg.supervisor.min_free_disk_mb})
                    continue
                self._epoch += 1
                self.state["epochs_started"] = self._epoch
                result = self._run_host_epoch(self._epoch, max_seconds=max_seconds, run_elapsed=time.monotonic() - started_mono)
                self.state["last_epoch"] = result
                self.state["last_maintenance"] = result.get("maintenance")
                self._epoch = self._epoch if self._epoch else 1
                if result["clean"]:
                    failures = 0
                    self.state["consecutive_failures"] = 0
                    self.state["epochs_completed"] = int(self.state.get("epochs_completed", 0)) + 1
                    host_reason = str(result.get("summary", {}).get("reason") or "")
                    if host_reason == "idle":
                        finish_reason = "idle"
                        break
                    if host_reason == "paused":
                        self._set_phase("PAUSED", last_reason="paused", pause=self.store.is_paused())
                        continue
                    self._set_phase("ACTIVE", last_reason=host_reason or "epoch_completed")
                    continue
                failures += 1
                self.state["consecutive_failures"] = failures
                self._event("epoch_failed", failures=failures, threshold=self.cfg.supervisor.failure_threshold, problems=result.get("problems"))
                if failures >= self.cfg.supervisor.failure_threshold:
                    if self.cfg.supervisor.pause_on_circuit_breaker:
                        self._safe_pause("supervisor_circuit_breaker", {"consecutive_failures": failures, "problems": result.get("problems"), "epoch": self._epoch})
                    self.state["last_reason"] = "circuit_breaker"
                    self._set_phase("CIRCUIT_OPEN", last_reason="circuit_breaker")
                    finish_reason = "circuit_breaker"
                    break
                delay_ms = min(self.cfg.supervisor.max_restart_backoff_ms, self.cfg.supervisor.restart_backoff_ms * (2 ** max(0, failures - 1)))
                self._set_phase("ACTIVE", last_reason=f"backoff_after_failure_{failures}")
                self._sleep_interruptible(delay_ms / 1000.0)
            self.state["reason"] = finish_reason
            self.state["phase"] = "STOPPED" if finish_reason not in ("circuit_breaker",) else "CIRCUIT_OPEN"
            self.state["ended_at_ms"] = now_ms()
            self._save_state()
            self._event("supervisor_stopped", reason=finish_reason)
            return {"ok": True, "phase": self.state["phase"], "reason": finish_reason, "epochs_started": self._epoch, "state_path": str(self.state_path), "events_path": str(self.event_path)}
        except ControllerLockError:
            raise
        except BaseException as exc:
            self.state["phase"] = "FAILED"
            self.state["error"] = f"{type(exc).__name__}: {exc}"
            self.state["traceback"] = traceback.format_exc()[-4000:]
            self.state["updated_at_ms"] = now_ms()
            self._save_state()
            self._event("supervisor_exception", error=self.state["error"], traceback=self.state["traceback"])
            raise
        finally:
            try:
                self.drain_path.unlink(missing_ok=True)
                if self._stop_requested():
                    self.stop_path.unlink(missing_ok=True)
                self.heartbeat_path.unlink(missing_ok=True)
            except OSError:
                pass
            self._restore_signals(previous)
            if self.lock is not None:
                self.lock.release()
                self.lock = None

    def _prepare_files(self) -> None:
        try:
            self.drain_path.unlink(missing_ok=True)
            self.stop_path.unlink(missing_ok=True)
            self.heartbeat_path.unlink(missing_ok=True)
            self.host_state_path.unlink(missing_ok=True)
        except OSError:
            pass

    def _safe_pause(self, reason: str, extra: dict[str, Any]) -> None:
        try:
            if self.store is not None:
                self.store.set_pause(reason, extra)
        except Exception as exc:
            self._event("pause_set_failed", reason=reason, error=f"{type(exc).__name__}: {exc}")
        self.state["pause"] = {"paused": True, "reason": reason, **extra}

    def _sleep_interruptible(self, seconds: float) -> None:
        deadline = time.monotonic() + max(0.0, seconds)
        while time.monotonic() < deadline:
            if self._stop_signal or self._stop_requested():
                return
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))

    # ------------------------------------------------------------------ one bounded host epoch
    def _host_env(self) -> dict[str, str]:
        src_root = str(Path(__file__).resolve().parents[1])
        paths: list[str] = [src_root]
        for p in self.cfg.python_paths:
            if str(p) not in paths:
                paths.append(str(p))
        return minimal_env(extra={"PYTHONPATH": os.pathsep.join(paths), "PYTHONUNBUFFERED": "1"})

    def _run_host_epoch(self, epoch: int, *, max_seconds: float | None = None, run_elapsed: float = 0.0) -> dict[str, Any]:
        assert self.store is not None
        self._epoch = epoch
        for p in (self.drain_path, self.heartbeat_path, self.host_state_path):
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass
        stdout_path = self.cfg.log_dir / f"host-epoch-{epoch}.stdout.log"
        stderr_path = self.cfg.log_dir / f"host-epoch-{epoch}.stderr.log"
        cmd = [
            sys.executable, "-m", "apr.host",
            "--config", str(self.cfg.path),
            "--epoch", str(epoch),
            "--drain-file", str(self.drain_path),
            "--label", f"{self.label}-{epoch}",
            "--lock-held",
        ]
        env = self._host_env()
        env["APR_SUPERVISOR_PID"] = str(os.getpid())
        proc_started_mono = time.monotonic()
        proc_started_wall = time.time()
        proc = None
        host_result: dict[str, Any] = {}
        forced = False
        forced_reason: str | None = None
        guard: str | None = None
        guard_detail: dict[str, Any] = {}
        drain_sent_at: float | None = None
        drain_reason: str | None = None
        spawn_error: str | None = None
        rc: int | None = None
        try:
            with open(stdout_path, "wb") as out_f, open(stderr_path, "wb") as err_f:
                proc = subprocess.Popen(
                    cmd, cwd=str(self.cfg.runtime_dir), env=env, stdin=subprocess.DEVNULL,
                    stdout=out_f, stderr=err_f, **popen_kwargs_new_group(),
                )
                self.state["host_pid"] = proc.pid
                self._set_phase("ACTIVE", host_pid=proc.pid, last_reason="starting_host")
                self._event("host_started", host_pid=proc.pid, epoch=epoch, stdout_path=str(stdout_path), stderr_path=str(stderr_path))
                max_rss_seen = 0.0
                while proc.poll() is None:
                    nowm = time.monotonic()
                    self._epoch = epoch
                    elapsed = nowm - proc_started_mono
                    if self._stop_signal or self._stop_requested():
                        if drain_sent_at is None:
                            drain_reason = "supervisor_stop"
                            self._request_host_drain(drain_reason)
                            drain_sent_at = nowm
                            self._set_phase("DRAINING", drain_reason=drain_reason, host_pid=proc.pid)
                    if drain_sent_at is None and elapsed >= self.cfg.supervisor.host_epoch_seconds:
                        drain_reason = "epoch_limit"
                        self._request_host_drain(drain_reason)
                        drain_sent_at = nowm
                        self._set_phase("DRAINING", drain_reason=drain_reason, host_pid=proc.pid)
                    if drain_sent_at is None and max_seconds is not None and run_elapsed + elapsed >= max_seconds:
                        drain_reason = "supervisor_max_seconds"
                        self._request_host_drain(drain_reason)
                        drain_sent_at = nowm
                        self._set_phase("DRAINING", drain_reason=drain_reason, host_pid=proc.pid)
                    rss = tree_rss_mb(proc.pid)
                    if rss is not None:
                        max_rss_seen = max(max_rss_seen, rss)
                        if drain_sent_at is None and rss >= self.cfg.supervisor.max_host_rss_mb:
                            guard = "memory_guard"
                            guard_detail = {"rss_mb": rss, "threshold_mb": self.cfg.supervisor.max_host_rss_mb}
                            drain_reason = "memory_guard"
                            self._request_host_drain(drain_reason)
                            drain_sent_at = nowm
                            self._set_phase("DRAINING", drain_reason=drain_reason, host_pid=proc.pid, guard=guard_detail)
                    if drain_sent_at is None:
                        free = free_disk_mb(self.cfg.runtime_dir)
                        if free < self.cfg.supervisor.min_free_disk_mb:
                            guard = "disk_guard"
                            guard_detail = {"free_disk_mb": free, "threshold_mb": self.cfg.supervisor.min_free_disk_mb}
                            self._safe_pause("supervisor_disk_guard", guard_detail)
                            drain_reason = "disk_guard"
                            self._request_host_drain(drain_reason)
                            drain_sent_at = nowm
                            self._set_phase("DRAINING", drain_reason=drain_reason, host_pid=proc.pid, guard=guard_detail)
                    # Heartbeat staleness check
                    last_hb = proc_started_wall
                    if self.heartbeat_path.is_file():
                        try:
                            last_hb = self.heartbeat_path.stat().st_mtime
                        except OSError:
                            pass
                    hb_stale = time.time() - last_hb > self.cfg.supervisor.heartbeat_stale_seconds
                    if hb_stale and (self.heartbeat_path.is_file() or elapsed >= self.cfg.supervisor.host_start_timeout_seconds):
                        forced = True
                        forced_reason = "heartbeat_stale"
                        self._event("host_heartbeat_stale", host_pid=proc.pid, age_s=round(time.time() - last_hb, 3))
                        terminate_process_tree(proc.pid, grace_seconds=0.1, force=True)
                        break
                    if drain_sent_at is not None and nowm - drain_sent_at >= self.cfg.supervisor.drain_grace_seconds:
                        forced = True
                        forced_reason = "drain_timeout"
                        self._event("host_drain_timeout", host_pid=proc.pid, drain_reason=drain_reason, grace_seconds=self.cfg.supervisor.drain_grace_seconds)
                        terminate_process_tree(proc.pid, grace_seconds=0.2, force=True)
                        break
                    time.sleep(0.03)
                rc = proc.wait()
        except Exception as exc:
            spawn_error = f"{type(exc).__name__}: {exc}"
            self._event("host_spawn_error", error=spawn_error)
            if proc is not None and proc.poll() is None:
                terminate_process_tree(proc.pid, grace_seconds=0.1, force=True)
                try:
                    rc = proc.wait(timeout=2)
                except Exception:
                    rc = None
        finally:
            try:
                self.drain_path.unlink(missing_ok=True)
            except OSError:
                pass
        if self.host_state_path.is_file():
            try:
                host_result = read_json(self.host_state_path)
            except Exception as exc:
                host_result = {"error": f"cannot read host state: {exc}"}
        if not host_result:
            # Fall back to the heartbeat's terminal payload if present.
            if self.heartbeat_path.is_file():
                try:
                    hb = read_json(self.heartbeat_path)
                    if hb.get("phase") in ("DONE", "FAILED"):
                        host_result = hb
                except Exception:
                    pass
        summary = host_result.get("summary") if isinstance(host_result, dict) else None
        problems: list[str] = []
        if spawn_error:
            problems.append(f"spawn_error={spawn_error}")
        if forced:
            problems.append(f"forced={forced_reason}")
        if rc != 0:
            problems.append(f"exit_code={rc}")
        if isinstance(host_result, dict) and host_result.get("error"):
            problems.append(f"host_error={host_result.get('error')}")
        if rc == 0 and host_result.get("epoch") not in (None, epoch, str(epoch)):
            problems.append(f"epoch_mismatch={host_result.get('epoch')}")
        clean = not problems
        # Maintenance runs only after the host process is gone.
        maintenance = self._run_maintenance(epoch)
        result = {
            "epoch": epoch,
            "clean": clean,
            "forced": forced,
            "forced_reason": forced_reason,
            "problems": problems,
            "exit_code": rc,
            "host_pid": proc.pid if proc is not None else None,
            "elapsed_ms": int((time.monotonic() - proc_started_mono) * 1000),
            "max_rss_mb_seen": round(max_rss_seen, 2) if "max_rss_seen" in locals() else None,
            "guard": guard,
            "guard_detail": guard_detail,
            "drain_reason": drain_reason,
            "summary": summary or {},
            "host_error": host_result.get("error") if isinstance(host_result, dict) else None,
            "maintenance": maintenance,
            "stdout_path": str(stdout_path),
            "stderr_path": str(stderr_path),
        }
        self._event("host_finished", **{k: v for k, v in result.items() if k not in ("maintenance",)})
        return result

    # ------------------------------------------------------------------ maintenance
    def _run_maintenance(self, epoch: int) -> dict[str, Any]:
        self._set_phase("MAINTENANCE", last_reason="maintenance")
        ctx = MaintenanceContext(self.cfg.runtime_dir, epoch, os.getpid())
        results: list[dict[str, Any]] = []
        app_hook = getattr(self.app, "maintenance", None)
        if callable(app_hook):
            try:
                out = app_hook(ctx)
                results.append({"hook": f"{getattr(self.app, 'name', 'app')}.maintenance", "status": "ok", "result": out})
            except Exception as exc:
                results.append({"hook": f"{getattr(self.app, 'name', 'app')}.maintenance", "status": "error", "error": f"{type(exc).__name__}: {exc}"})
        for name, backend in self.backends.items():
            try:
                out = backend.maintenance(ctx)
                results.append(out if isinstance(out, dict) else {"hook": f"{name}.maintenance", "status": "ok", "result": out})
            except Exception as exc:
                results.append({"hook": f"{name}.maintenance", "status": "error", "error": f"{type(exc).__name__}: {exc}"})
        try:
            art = ArtifactStore(self.cfg.runtime_dir, max_artifact_bytes=self.cfg.quality.max_artifact_bytes)
            cutoff = ctx.now_ms() - int(self.cfg.runtime.work_retention_hours * 3600 * 1000)
            pruned = art.prune_workspaces(older_than_ms=cutoff)
            results.append({"hook": "workspace_prune", "status": "ok", **pruned})
        except Exception as exc:
            results.append({"hook": "workspace_prune", "status": "error", "error": f"{type(exc).__name__}: {exc}"})
        self._event("maintenance_finished", epoch=epoch, results=results)
        return {"epoch": epoch, "hooks": results}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="apr.supervisor")
    parser.add_argument("--config", required=True)
    parser.add_argument("--label", default="production")
    parser.add_argument("--max-epochs", type=int, default=None)
    parser.add_argument("--max-seconds", type=float, default=None)
    args = parser.parse_args(argv)
    try:
        sup = Supervisor(args.config, label=args.label)
        out = sup.run(max_epochs=args.max_epochs, max_seconds=args.max_seconds)
        print(json.dumps(out, ensure_ascii=False))
        return 0 if out.get("phase") == "STOPPED" else 1
    except ControllerLockError as exc:
        print(json.dumps({"ok": False, "error": exc.code, "message": exc.message}, ensure_ascii=False))
        return 4
    except AprError as exc:
        print(json.dumps({"ok": False, "error": exc.code, "message": exc.message}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
