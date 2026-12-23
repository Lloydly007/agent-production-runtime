"""Run the accelerated 40-item / 120-task simulation and save evidence."""
from __future__ import annotations

import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from tests.simulation_app import run_simulation
from apr.artifacts import ArtifactStore
from apr.metrics import build_report, export_events, verify_runtime
from apr.util import atomic_write_json


def main() -> int:
    base = ROOT / "runs" / "simulation-demo"
    if base.exists():
        ArtifactStore._rmtree(base)
    cfg, rt, summary = run_simulation(base, items=40, seed=7)
    report = build_report(cfg)
    verify = verify_runtime(cfg)
    ev = export_events(cfg, ROOT / "evidence" / "simulation-events.jsonl")
    atomic_write_json(ROOT / "evidence" / "simulation-summary.json", {"run_summary": summary, "config_hash": cfg.config_hash})
    atomic_write_json(ROOT / "evidence" / "simulation-report.json", report)
    atomic_write_json(ROOT / "evidence" / "simulation-verify.json", verify)
    print(json.dumps({
        "tasks": report["tasks"]["total"], "status": report["tasks"]["by_status"],
        "retried_tasks": report["tasks"]["tasks_with_retries"], "attempt_failure_classes": report["attempts"]["by_error_class"],
        "submissions": report["artifacts"]["effective_outputs"], "versions": report["artifacts"]["versions"],
        "reviews": report["artifacts"]["reviews_total"], "wall_ms": summary["wall_ms"],
        "concurrency": {k: report["concurrency"][k] for k in ("configured_max_running", "max_active_workers", "max_db_running", "max_awaiting_ingest", "samples")},
        "timings_ms": report["timings_ms"], "verify": verify["ok"], "events": ev["count"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
