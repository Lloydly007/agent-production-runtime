"""Optional limited live probe of the real DSH headless CLI through DSHHeadlessBackend.

Uses a brand-new isolated HOME/DSH_HOME and never copies credentials or profile
configuration from any production workspace. If no credential is available in
that isolated home, the expected outcome is a clean, recorded failure rather
than a fabricated model response. Set APR_RUN_LIVE_DSH=1 to run.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from tests.support import make_config, REPO_ROOT
from apr.metrics import build_report
from apr.runtime import Runtime
from apr.util import to_iso


def main() -> int:
    if os.environ.get("APR_RUN_LIVE_DSH") != "1":
        print("set APR_RUN_LIVE_DSH=1 to run the limited live DSH CLI probe")
        return 2
    exe = Path(r"D:\next\DSH NEXT\DSH NEXT.exe")
    cli = Path(r"D:\next\DSH NEXT\resources\app.asar\node_modules\@deepseek-ai\dsh\lib\bin.js")
    # cli_path lives inside app.asar (a virtual Electron path), so only the executable is checked on disk.
    if not exe.is_file():
        print(json.dumps({"ok": False, "probe": "dsh_live", "reason": "DSH_NOT_INSTALLED", "checked_at": to_iso(None)}, ensure_ascii=False, indent=2))
        return 0
    home = Path(tempfile.mkdtemp(prefix="apr-dsh-adapter-live-"))
    try:
        dsh_spec = {
            "type": "dsh_headless",
            "executable": str(exe),
            "cli_path": str(cli),
            "profile": "headless",
            "permission_mode": "workspace-write",
            "approval_policy": "never",
            "runtime_home": str(home),
            "dsh_home": str(home / ".dsh"),
        }
        cfg = make_config(
            home,
            application="tests.support:echo_app",
            app_config={},
            backends={"dsh": dsh_spec},
            default_backend="dsh",
            python_paths=[str(REPO_ROOT)],
            scheduler={"max_running": 1, "lease_ms": 8000, "heartbeat_interval_ms": 500, "poll_interval_ms": 25},
            runtime={"exit_when_idle": True, "idle_grace_ms": 120, "metrics_interval_ms": 100, "cancel_grace_ms": 1000, "db_busy_retry_ms": 500},
        )
        rt = Runtime(cfg)
        rt.store.apply_plan(rt.workflow_id, rt.app_config_version, [{
            "dedup_key": "dsh-live-probe",
            "task_type": "echo",
            "role": "worker",
            "backend": "dsh",
            "max_attempts": 1,
            "timeout_ms": 30000,
            "input": {"value": "probe", "logical_key": "probe:out", "instructions": "Reply with exactly APR_DSH_OK. Do not use tools and do not write artifacts."},
        }])
        summary = rt.run(max_seconds=40)
        task = rt.store.get_task_by_key(rt.workflow_id, "dsh-live-probe")
        attempt = rt.store._read(lambda conn: dict(conn.execute("SELECT * FROM task_attempts ORDER BY attempt_no DESC LIMIT 1").fetchone()))
        diag = json.loads(attempt.get("diagnostics_json") or "{}")
        usage = rt.store.list_usage()
        report = build_report(cfg)
        out = {
            "probe": "DSHHeadlessBackend + real installed DSH headless CLI, isolated HOME/DSH_HOME, no copied credentials",
            "at": to_iso(rt.store.now_ms()),
            "task_status": task["status"],
            "attempts": task["attempts"],
            "error_code": task.get("error_code"),
            "error_class": task.get("error_class"),
            "error_message": (task.get("error_message") or "")[:500],
            "session_id_captured": diag.get("session_id"),
            "cli_exit_code": diag.get("worker_exit_code"),
            "credential_missing": "MISSING_CREDENTIAL" in ((diag.get("stderr_tail") or "") + (task.get("error_message") or "")),
            "usage_sources": [u["source"] for u in usage],
            "model_tokens_fabricated": False,
            "runtime_summary": summary,
            "real_model_inference_completed": task["status"] == "succeeded",
            "note": "A clean failure with MISSING_CREDENTIAL verifies real CLI launch, event/session capture, sandboxed environment and honest error handling; it does not verify a long real-model production run.",
        }
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    finally:
        shutil.rmtree(home, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
