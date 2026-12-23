"""Command-line interface for Agent Production Runtime."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from . import __version__
from .config import load_application, load_config
from .errors import AprError, ControllerLockError
from .host import Host
from .locking import FileLock
from .metrics import build_report, export_events, render_markdown, status_summary, verify_runtime
from .store import Store
from .supervisor import Supervisor
from .util import atomic_write_json, now_ms


def _add_config(p: argparse.ArgumentParser) -> None:
    p.add_argument("--config", "-c", default=argparse.SUPPRESS, help="path to APR JSON configuration")


def _config_path(args) -> str:
    path = getattr(args, "config", None)
    if not path:
        raise AprError("CONFIG_REQUIRED", "provide --config path/to/config.json")
    return path


def _print_json(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True))


def cmd_init(args) -> int:
    cfg = load_config(_config_path(args))
    cfg.runtime_dir.mkdir(parents=True, exist_ok=True)
    cfg.state_dir.mkdir(parents=True, exist_ok=True)
    lock = FileLock(cfg.state_dir / "controller.lock", "controller").acquire({"pid": __import__("os").getpid(), "role": "init", "started_at_ms": now_ms()})
    try:
        app = load_application(cfg)
        store = Store(cfg.db_path, busy_timeout_ms=150, busy_retry_ms=cfg.runtime.db_busy_retry_ms)
        store.set_meta("application", str(getattr(app, "name", cfg.application)))
        store.set_meta("config_hash", cfg.config_hash)
        store.set_meta("config_snapshot", json.dumps(cfg.public_snapshot(), ensure_ascii=False, sort_keys=True))
        store.set_meta("app_config_version", str(getattr(app, "config_version", "1")))
        for key, policy in cfg.budgets.items():
            store.set_budget(key, policy)
        out = {"ok": True, "runtime_dir": str(cfg.runtime_dir), "db_path": str(cfg.db_path), "application": getattr(app, "name", cfg.application), "config_hash": cfg.config_hash}
        _print_json(out)
        return 0
    finally:
        lock.release()


def cmd_run(args) -> int:
    try:
        host = Host(args.config, acquire_lock=True, label=args.label or "run")
    except ControllerLockError as exc:
        _print_json({"ok": False, "error": exc.code, "message": exc.message})
        return 4
    except AprError as exc:
        _print_json({"ok": False, "error": exc.code, "message": exc.message})
        return 2
    result = host.run(
        max_seconds=args.max_seconds,
        exit_when_idle=(True if args.exit_when_idle else None),
        idle_grace_ms=args.idle_grace_ms,
        drain_grace_seconds=args.drain_grace_seconds,
    )
    _print_json(result)
    return 0 if result.get("exit_code") == 0 else 1


def cmd_supervise(args) -> int:
    try:
        sup = Supervisor(args.config, label=args.label)
        out = sup.run(max_epochs=args.max_epochs, max_seconds=args.max_seconds)
        _print_json(out)
        return 0 if out.get("phase") == "STOPPED" else 1
    except ControllerLockError as exc:
        _print_json({"ok": False, "error": exc.code, "message": exc.message})
        return 4
    except AprError as exc:
        _print_json({"ok": False, "error": exc.code, "message": exc.message})
        return 2


def cmd_pause(args) -> int:
    cfg = load_config(_config_path(args))
    if not cfg.db_path.is_file():
        _print_json({"ok": False, "error": "DB_NOT_FOUND"})
        return 2
    store = Store(cfg.db_path, busy_timeout_ms=150, busy_retry_ms=cfg.runtime.db_busy_retry_ms)
    value = store.set_pause(args.reason)
    _print_json({"ok": True, "paused": value})
    return 0


def cmd_resume(args) -> int:
    cfg = load_config(_config_path(args))
    if not cfg.db_path.is_file():
        _print_json({"ok": False, "error": "DB_NOT_FOUND"})
        return 2
    store = Store(cfg.db_path, busy_timeout_ms=150, busy_retry_ms=cfg.runtime.db_busy_retry_ms)
    value = store.clear_pause()
    _print_json({"ok": True, "paused": value})
    return 0


def cmd_stop(args) -> int:
    cfg = load_config(_config_path(args))
    cfg.state_dir.mkdir(parents=True, exist_ok=True)
    payload = {"requested_at_ms": now_ms(), "reason": args.reason or "operator_stop"}
    atomic_write_json(cfg.state_dir / "stop.request", payload, indent=None)
    _print_json({"ok": True, "stop_request": str(cfg.state_dir / "stop.request"), **payload})
    return 0


def cmd_status(args) -> int:
    cfg = load_config(_config_path(args))
    _print_json(status_summary(cfg))
    return 0


def cmd_submit(args) -> int:
    cfg = load_config(_config_path(args))
    if args.file:
        raw = json.loads(Path(args.file).read_text(encoding="utf-8"))
    elif args.spec:
        raw = json.loads(args.spec)
    else:
        _print_json({"ok": False, "error": "SUBMIT_INPUT_REQUIRED", "message": "use --file or --spec"})
        return 2
    items = raw if isinstance(raw, list) else [raw]
    proposals: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            _print_json({"ok": False, "error": "INVALID_TASK", "message": "task specification must be an object"})
            return 2
        p = dict(item)
        p.setdefault("backend", cfg.default_backend)
        p.setdefault("max_attempts", 3)
        p.setdefault("timeout_ms", 60_000)
        p.setdefault("input", {})
        proposals.append(p)
    app = load_application(cfg)
    store = Store(cfg.db_path, busy_timeout_ms=150, busy_retry_ms=cfg.runtime.db_busy_retry_ms)
    workflow_id = str(getattr(app, "workflow_id", None) or getattr(app, "name", None) or "main")
    config_version = str(getattr(app, "config_version", "1"))
    res = store.apply_plan(workflow_id, config_version, proposals, role_wip_limits=cfg.scheduler.role_wip_limits, max_pending=cfg.scheduler.max_pending)
    _print_json({"ok": not res["skipped"], "workflow_id": workflow_id, **res})
    return 0 if not res["skipped"] else 1


def cmd_events(args) -> int:
    cfg = load_config(_config_path(args))
    res = export_events(cfg, out_path=args.out, since_id=args.since_id, kind=args.kind)
    if args.out:
        _print_json({"ok": True, "count": res["count"], "out": res["out"]})
    else:
        _print_json({"count": res["count"], "events": res.get("events") or []})
    return 0


def cmd_report(args) -> int:
    cfg = load_config(_config_path(args))
    report = build_report(cfg, include_integrity=not args.no_integrity)
    fmt = args.format or ("json" if args.json else None)
    if args.out:
        out = Path(args.out)
        if fmt is None:
            fmt = "json" if out.suffix.lower() == ".json" else "markdown"
        out.parent.mkdir(parents=True, exist_ok=True)
        if fmt == "json":
            out.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        else:
            out.write_text(render_markdown(report), encoding="utf-8")
        _print_json({"ok": True, "format": fmt, "out": str(out.resolve())})
        return 0
    if fmt == "json":
        _print_json(report)
    else:
        print(render_markdown(report), end="")
    return 0


def cmd_verify(args) -> int:
    cfg = load_config(_config_path(args))
    res = verify_runtime(cfg)
    _print_json(res)
    return 0 if res.get("ok") else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="apr", description="Agent Production Runtime CLI")
    parser.add_argument("--config", "-c", default=None)
    parser.add_argument("--version", action="version", version=f"apr {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="initialize isolated runtime state and validate configuration")
    _add_config(p)
    p.set_defaults(func=cmd_init)

    p = sub.add_parser("run", help="run a bounded runtime epoch in the foreground")
    _add_config(p)
    p.add_argument("--label", default=None)
    p.add_argument("--max-seconds", type=float, default=None)
    p.add_argument("--exit-when-idle", action="store_true", default=None)
    p.add_argument("--idle-grace-ms", type=int, default=None)
    p.add_argument("--drain-grace-seconds", type=float, default=None)
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("supervise", help="supervise bounded host epochs with drain, resource guards and circuit breaker")
    _add_config(p)
    p.add_argument("--label", default="production")
    p.add_argument("--max-epochs", type=int, default=None)
    p.add_argument("--max-seconds", type=float, default=None)
    p.set_defaults(func=cmd_supervise)

    p = sub.add_parser("pause", help="set the global production pause gate")
    _add_config(p)
    p.add_argument("--reason", default="operator_pause")
    p.set_defaults(func=cmd_pause)

    p = sub.add_parser("resume", help="clear the global production pause gate")
    _add_config(p)
    p.set_defaults(func=cmd_resume)

    p = sub.add_parser("stop", help="request graceful supervisor stop")
    _add_config(p)
    p.add_argument("--reason", default=None)
    p.set_defaults(func=cmd_stop)

    p = sub.add_parser("status", help="strictly read-only snapshot of durable runtime state")
    _add_config(p)
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("submit", help="propose one or more tasks from JSON")
    _add_config(p)
    p.add_argument("--file", default=None)
    p.add_argument("--spec", default=None)
    p.set_defaults(func=cmd_submit)

    p = sub.add_parser("events", help="read or export the append-only event log")
    _add_config(p)
    p.add_argument("--out", default=None)
    p.add_argument("--since-id", type=int, default=None)
    p.add_argument("--kind", default=None)
    p.set_defaults(func=cmd_events)

    p = sub.add_parser("report", help="compute metrics and reports from durable state")
    _add_config(p)
    p.add_argument("--out", default=None)
    p.add_argument("--format", choices=["json", "markdown"], default=None)
    p.add_argument("--json", action="store_true")
    p.add_argument("--no-integrity", action="store_true")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("verify", help="verify SQLite, immutable metadata, digest bindings and CAS blobs")
    _add_config(p)
    p.set_defaults(func=cmd_verify)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except ControllerLockError as exc:
        _print_json({"ok": False, "error": exc.code, "message": exc.message})
        return 4
    except AprError as exc:
        _print_json({"ok": False, "error": exc.code, "message": exc.message})
        return 2
    except KeyboardInterrupt:
        _print_json({"ok": False, "error": "INTERRUPTED"})
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
