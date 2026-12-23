"""Entrypoint for the isolated local process backend (one attempt per process)."""
from __future__ import annotations

import argparse
import importlib
import json
import sys
import time
import traceback
from pathlib import Path

from .context import HandlerContext
from .errors import ExecutionCancelled, WorkerFailure
from .util import atomic_write_json


def _load_app(request: dict):
    for p in request.get("python_paths") or []:
        if p and p not in sys.path:
            sys.path.insert(0, str(p))
    module_name, _, attr = str(request["application_spec"]).partition(":")
    module = importlib.import_module(module_name)
    factory = getattr(module, attr)
    return factory(dict(request.get("application_config") or {}))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="apr.worker_process")
    parser.add_argument("--request", required=True)
    args = parser.parse_args(argv)
    req_path = Path(args.request).resolve()
    ws = req_path.parent
    try:
        request = json.loads(req_path.read_text(encoding="utf-8"))
    except Exception:
        traceback.print_exc()
        return 2
    ctx = HandlerContext(request, ws, application_config=dict(request.get("application_config") or {}), control=None)
    try:
        app = _load_app(request)
        app.execute(ctx)
        manifest = ctx.manifest(ok=True)
    except WorkerFailure as exc:
        manifest = ctx.manifest(ok=False, error={"code": exc.code, "message": exc.message, "class": exc.error_class, "retryable": exc.retryable})
    except ExecutionCancelled as exc:
        manifest = ctx.manifest(ok=False, error={"code": "WORKER_CANCELLED", "message": str(exc), "class": "cancelled", "retryable": True})
    except Exception as exc:
        traceback.print_exc()
        manifest = ctx.manifest(ok=False, error={"code": "HANDLER_EXCEPTION", "message": f"{type(exc).__name__}: {exc}", "class": "backend", "retryable": True})
    manifest["finished_at_ms"] = int(time.time() * 1000)
    atomic_write_json(ws / "result.json", manifest, indent=None)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
