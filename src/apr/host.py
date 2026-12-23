"""Bounded runtime host process and its heartbeat lifecycle files."""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any

from .config import load_config
from .errors import AprError, ControllerLockError
from .locking import FileLock
from .runtime import Runtime
from .util import atomic_write_json, now_ms, read_json


class Host:
    def __init__(
        self,
        config_path: str | Path,
        *,
        acquire_lock: bool = True,
        label: str | None = None,
        host_id: str | None = None,
        test_hooks: dict[str, Any] | None = None,
    ):
        self.config_path = Path(config_path).resolve()
        self.cfg = load_config(self.config_path)
        self.acquire_lock_flag = acquire_lock
        self.label = label
        self.lock: FileLock | None = None
        self.cfg.state_dir.mkdir(parents=True, exist_ok=True)
        self.cfg.log_dir.mkdir(parents=True, exist_ok=True)
        self.heartbeat_path = self.cfg.state_dir / "host-heartbeat.json"
        self.host_state_path = self.cfg.state_dir / "host.json"
        self.epoch = os.environ.get("APR_EPOCH") or label or "0"
        if acquire_lock:
            self.lock = FileLock(self.cfg.state_dir / "controller.lock", "controller").acquire(
                {"pid": os.getpid(), "role": "host", "started_at_ms": now_ms(), "label": label}
            )
        try:
            self.runtime = Runtime(self.cfg, host_id=host_id, test_hooks=test_hooks)
        except BaseException:
            if self.lock is not None:
                self.lock.release()
            raise
        self._hb_stop = threading.Event()
        self._hb_thread: threading.Thread | None = None

    def _write_heartbeat(self) -> None:
        active = len(self.runtime.active)
        phase = "DRAINING" if self.runtime._drain_reason else "ACTIVE"
        payload = {
            "pid": os.getpid(),
            "host_id": self.runtime.host_id,
            "epoch": self.epoch,
            "label": self.label,
            "phase": phase,
            "drain_reason": self.runtime._drain_reason,
            "active_workers": active,
            "updated_at_ms": now_ms(),
        }
        try:
            atomic_write_json(self.heartbeat_path, payload, indent=None)
        except OSError:
            pass

    def _heartbeat_loop(self) -> None:
        interval = max(0.05, min(0.5, self.cfg.supervisor.heartbeat_stale_seconds / 5.0))
        while not self._hb_stop.wait(interval):
            self._write_heartbeat()

    def _install_signals(self):
        previous = {}
        counter = {"signals": 0}

        def handler(signum, frame):
            counter["signals"] += 1
            if counter["signals"] == 1:
                self.runtime.request_drain(f"signal:{signum}")
                self._write_heartbeat()
            else:
                # Second signal cancels active workers cooperatively (they requeue cleanly).
                self.runtime.request_drain("signal_force")
                for active in list(self.runtime.active.values()):
                    active.control.request_stop("signal_force")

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

    def run(
        self,
        *,
        drain_file: str | Path | None = None,
        max_seconds: float | None = None,
        exit_when_idle: bool | None = None,
        idle_grace_ms: int | None = None,
        drain_grace_seconds: float | None = None,
    ) -> dict[str, Any]:
        self._write_heartbeat()
        self._hb_thread = threading.Thread(target=self._heartbeat_loop, name="apr-host-heartbeat", daemon=True)
        self._hb_thread.start()
        previous = self._install_signals()
        start_ms = now_ms()
        error: str | None = None
        try:
            summary = self.runtime.run(
                max_seconds=max_seconds,
                exit_when_idle=exit_when_idle,
                idle_grace_ms=idle_grace_ms,
                drain_grace_seconds=drain_grace_seconds,
                drain_file=drain_file,
                label=self.label,
            )
        except BaseException as exc:
            error = f"{type(exc).__name__}: {exc}"
            self._append_error(traceback.format_exc())
            summary = {
                "host_id": self.runtime.host_id,
                "reason": "exception",
                "error": error,
                "started_at_ms": start_ms,
                "ended_at_ms": now_ms(),
            }
        finally:
            self._hb_stop.set()
            if self._hb_thread is not None:
                self._hb_thread.join(timeout=1.0)
            self._write_heartbeat()
            self._restore_signals(previous)
        phase = "FAILED" if error else "DONE"
        payload = {
            "pid": os.getpid(),
            "host_id": self.runtime.host_id,
            "epoch": self.epoch,
            "label": self.label,
            "phase": phase,
            "drain_reason": self.runtime._drain_reason,
            "active_workers": len(self.runtime.active),
            "updated_at_ms": now_ms(),
            "summary": summary,
            "error": error,
            "exit_code": 1 if error else 0,
        }
        try:
            atomic_write_json(self.heartbeat_path, payload, indent=None)
            atomic_write_json(self.host_state_path, payload)
        except OSError:
            pass
        if self.lock is not None:
            self.lock.release()
            self.lock = None
        return payload

    def _append_error(self, text: str) -> None:
        try:
            with open(self.cfg.log_dir / "host-errors.log", "a", encoding="utf-8") as f:
                f.write(f"\n===== {now_ms()} pid={os.getpid()} =====\n{text}\n")
        except OSError:
            pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="apr.host")
    parser.add_argument("--config", required=True)
    parser.add_argument("--drain-file", default=None)
    parser.add_argument("--label", default=None)
    parser.add_argument("--epoch", default=None)
    parser.add_argument("--lock-held", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--max-seconds", type=float, default=None)
    parser.add_argument("--exit-when-idle", action="store_true")
    parser.add_argument("--idle-grace-ms", type=int, default=None)
    parser.add_argument("--drain-grace-seconds", type=float, default=None)
    args = parser.parse_args(argv)
    if args.epoch is not None:
        os.environ["APR_EPOCH"] = str(args.epoch)
    label = args.label or (f"epoch-{args.epoch}" if args.epoch else None)
    try:
        host = Host(args.config, acquire_lock=not args.lock_held, label=label)
    except ControllerLockError as exc:
        print(json.dumps({"ok": False, "error": exc.code, "message": exc.message}, ensure_ascii=False))
        return 4
    except AprError as exc:
        print(json.dumps({"ok": False, "error": exc.code, "message": exc.message}, ensure_ascii=False))
        return 2
    result = host.run(
        drain_file=args.drain_file,
        max_seconds=args.max_seconds,
        exit_when_idle=(True if args.exit_when_idle else None),
        idle_grace_ms=args.idle_grace_ms,
        drain_grace_seconds=args.drain_grace_seconds,
    )
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("exit_code") == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
