"""Subprocess environment isolation, process-tree control, and sampling helpers."""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

try:
    import psutil  # type: ignore
except Exception:  # pragma: no cover - fallback path is tested only when dependency absent
    psutil = None


SECURITY_SENSITIVE_ENV_MARKERS = (
    "KEY",
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "CREDENTIAL",
    "COOKIE",
    "AUTH",
)


def minimal_env(extra: dict[str, str] | None = None, passthrough: list[str] | None = None, *, extra_allow_security_names: bool = False) -> dict[str, str]:
    """Build a child environment without inheriting the caller's full environment.

    By default only OS bootstrap variables are inherited. ``passthrough`` names are
    read from the current process at launch time; their values are never persisted.
    """
    env: dict[str, str] = {}
    for key in (
        "PATH",
        "PATHEXT",
        "SYSTEMROOT",
        "SYSTEMDRIVE",
        "WINDIR",
        "COMSPEC",
        "TEMP",
        "TMP",
        "TMPDIR",
        "HOME",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "LANG",
        "LC_ALL",
        "PYTHONIOENCODING",
        "SYSTEMROOT",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
    ):
        val = os.environ.get(key)
        if val is not None:
            env[key] = val
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.setdefault("PYTHONUTF8", "1")
    if passthrough:
        for key in passthrough:
            if not key or "=" in key or "\x00" in key:
                raise ValueError(f"invalid environment variable name: {key!r}")
            if not extra_allow_security_names and any(m in key.upper() for m in SECURITY_SENSITIVE_ENV_MARKERS):
                raise ValueError(
                    f"refusing to pass potentially secret-bearing env var {key!r} implicitly; "
                    "configure backend credentials explicitly in its isolated environment"
                )
            if key in os.environ:
                env[key] = os.environ[key]
    if extra:
        for key, val in extra.items():
            env[str(key)] = str(val)
    return env


def popen_kwargs_new_group() -> dict[str, Any]:
    if os.name == "nt":
        return {"creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "CREATE_NO_WINDOW", 0)}
    return {"start_new_session": True}


def _process_tree(pid: int):
    if psutil is not None:
        try:
            root = psutil.Process(pid)
            return [root] + root.children(recursive=True)
        except Exception:
            return []
    return []


def terminate_process_tree(pid: int | None, grace_seconds: float = 1.0, *, force: bool = False) -> None:
    """Terminate a worker process tree; graceful first, then force after grace."""
    if not pid:
        return
    if psutil is not None:
        try:
            root = psutil.Process(pid)
        except Exception:
            return
        procs = _process_tree(pid)
        if not force:
            for p in reversed(procs):
                try:
                    p.terminate()
                except Exception:
                    pass
            _gone, alive = psutil.wait_procs(procs, timeout=max(0.0, grace_seconds))
            if not alive:
                return
            procs = alive
        for p in reversed(procs):
            try:
                p.kill()
            except Exception:
                pass
        psutil.wait_procs(procs, timeout=1.0)
        return
    # Fallback without psutil (platform-limited; dependency is declared in normal installs).
    try:
        if os.name == "nt":
            args = ["taskkill", "/PID", str(pid), "/T"] + (["/F"] if force else [])
            subprocess.run(args, capture_output=True, timeout=10)
        else:
            os.killpg(os.getpgid(pid), signal.SIGKILL if force else signal.SIGTERM)
    except Exception:
        pass


def process_alive(pid: int | None) -> bool:
    if not pid:
        return False
    if psutil is not None:
        try:
            return psutil.pid_exists(pid) and psutil.Process(pid).is_running()
        except Exception:
            return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def sample_process_tree(pid: int | None) -> dict[str, Any]:
    """Observed OS-level memory and CPU for a process tree at one moment."""
    if not pid:
        return {"rss_bytes": None, "cpu_ms": None, "process_count": 0}
    if psutil is None:
        return {"rss_bytes": None, "cpu_ms": None, "process_count": 0}
    procs = _process_tree(pid)
    if not procs:
        return {"rss_bytes": 0, "cpu_ms": 0.0, "process_count": 0}
    rss = 0
    cpu_ms = 0.0
    count = 0
    for p in procs:
        try:
            info = p.memory_info()
            rss += int(info.rss)
            cpu_ms += sum(p.cpu_times()[:2]) * 1000.0
            count += 1
        except Exception:
            continue
    return {"rss_bytes": rss, "cpu_ms": round(cpu_ms, 2), "process_count": count}


def tree_rss_mb(pid: int | None) -> float | None:
    info = sample_process_tree(pid)
    return None if info["rss_bytes"] is None else round(info["rss_bytes"] / (1024 * 1024), 2)


def free_disk_mb(path: Path | str) -> float:
    import shutil

    usage = shutil.disk_usage(str(path))
    return round(usage.free / (1024 * 1024), 2)

