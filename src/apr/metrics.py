"""Read-only reporting, integrity verification and metrics computation."""
from __future__ import annotations

import json
import math
import shutil
import sqlite3
import tempfile
import time
from pathlib import Path
from typing import Any

from .artifacts import ArtifactStore
from .config import ResolvedConfig, load_config
from .errors import AprError
from .util import canonical_json, now_ms, read_json, sha256_file, to_iso


class ReadOnlyDB:
    """Query a private file copy; the source DB/WAL/SHM are never opened by SQLite.

    This guarantees status/report/verify do not create sidecar files or mutate the
    live runtime database. When a host is actively writing, the file copy is a
    point-in-time approximation; when production is quiescent it is exact.
    """

    def __init__(self, db_path: Path):
        self.db_path = Path(db_path).resolve()
        if not self.db_path.is_file():
            raise AprError("DB_NOT_FOUND", f"database not found: {self.db_path}")
        self._tmpdir = tempfile.TemporaryDirectory(prefix="apr-ro-snapshot-")
        local = Path(self._tmpdir.name) / self.db_path.name
        shutil.copyfile(self.db_path, local)
        for suffix in ("-wal", "-journal"):
            sidecar = Path(str(self.db_path) + suffix)
            if sidecar.is_file():
                shutil.copyfile(sidecar, Path(str(local) + suffix))
        self._local_path = local
        self.conn = sqlite3.connect(str(local), timeout=3.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA query_only = ON")
        self.conn.execute("PRAGMA busy_timeout = 2000")

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass
        try:
            self._tmpdir.cleanup()
        except Exception:
            pass

    def query(self, sql: str, args: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        return [dict(r) for r in self.conn.execute(sql, args).fetchall()]

    def one(self, sql: str, args: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        row = self.conn.execute(sql, args).fetchone()
        return None if row is None else dict(row)

    def scalar(self, sql: str, args: tuple[Any, ...] = ()) -> Any:
        row = self.conn.execute(sql, args).fetchone()
        return None if row is None else row[0]


def _percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(math.ceil((p / 100.0) * len(ordered))) - 1))
    return ordered[index]


def _stats(values: list[float]) -> dict[str, Any]:
    clean = [float(v) for v in values if v is not None]
    if not clean:
        return {"n": 0, "avg": None, "p50": None, "p95": None, "max": None}
    return {
        "n": len(clean),
        "avg": round(sum(clean) / len(clean), 2),
        "p50": round(_percentile(clean, 50) or 0.0, 2),
        "p95": round(_percentile(clean, 95) or 0.0, 2),
        "max": round(max(clean), 2),
    }


def _read_json_file(path: Path) -> dict[str, Any] | None:
    try:
        if path.is_file():
            data = read_json(path)
            return data if isinstance(data, dict) else None
    except Exception:
        return None
    return None


def _critical_path(tasks: list[dict[str, Any]], deps: list[dict[str, str]], attempts: dict[str, dict[str, Any]]) -> dict[str, Any]:
    by_id = {str(t["id"]): t for t in tasks}
    preds: dict[str, list[str]] = {tid: [] for tid in by_id}
    for d in deps:
        if d["task_id"] in preds and d["depends_on"] in by_id:
            preds[d["task_id"]].append(d["depends_on"])
    # Topological sort (Kahn).
    children: dict[str, list[str]] = {tid: [] for tid in by_id}
    indeg: dict[str, int] = {tid: len(preds[tid]) for tid in by_id}
    for tid, ps in preds.items():
        for p in ps:
            children[p].append(tid)
    queue = sorted([tid for tid, n in indeg.items() if n == 0], key=lambda tid: (int(by_id[tid]["created_at_ms"]), tid))
    order: list[str] = []
    while queue:
        tid = queue.pop(0)
        order.append(tid)
        for c in sorted(children[tid]):
            indeg[c] -= 1
            if indeg[c] == 0:
                queue.append(c)
        queue.sort(key=lambda x: (int(by_id[x]["created_at_ms"]), x))
    if len(order) != len(by_id):
        return {"available": False, "reason": "dependency cycle or unknown task in graph", "critical_path_dedup_keys": [], "total_duration_ms": None}
    best: dict[str, float] = {}
    parent: dict[str, str | None] = {}
    for tid in order:
        t = by_id[tid]
        dur = 0.0
        att = attempts.get(tid)
        if att and att.get("started_at_ms") and att.get("finished_executing_at_ms"):
            dur = max(0.0, float(att["finished_executing_at_ms"] - att["started_at_ms"]))
        best_prev = 0.0
        best_pred = None
        for p in preds[tid]:
            if best.get(p, 0.0) > best_prev:
                best_prev = best[p]
                best_pred = p
        best[tid] = best_prev + dur
        parent[tid] = best_pred
    end = max(best, key=lambda tid: (best[tid], int(by_id[tid]["created_at_ms"])), default=None)
    path: list[str] = []
    cur = end
    while cur is not None:
        path.append(str(by_id[cur]["dedup_key"]))
        cur = parent.get(cur)
    path.reverse()
    return {
        "available": True,
        "definition": "longest dependency chain by cumulative worker execution duration of each task's latest attempt",
        "critical_path_dedup_keys": path,
        "total_duration_ms": round(best.get(end, 0.0), 2) if end else 0.0,
    }


def build_report(cfg_or_path: ResolvedConfig | str | Path, *, include_integrity: bool = True, include_critical_path: bool = True) -> dict[str, Any]:
    cfg = cfg_or_path if isinstance(cfg_or_path, ResolvedConfig) else load_config(cfg_or_path)
    db = ReadOnlyDB(cfg.db_path)
    try:
        meta_rows = db.query("SELECT key, value FROM meta ORDER BY key")
        meta = {str(r["key"]): str(r["value"]) for r in meta_rows}
        backend_caps = {}
        try:
            backend_caps = json.loads(meta.get("backend_capabilities", "{}"))
        except Exception:
            backend_caps = {}
        tasks = db.query("SELECT * FROM tasks ORDER BY created_at_ms ASC, id ASC")
        attempts = db.query("SELECT * FROM task_attempts ORDER BY claimed_at_ms ASC, id ASC")
        deps = db.query("SELECT task_id, depends_on FROM task_deps")
        versions = db.query("SELECT * FROM artifact_versions")
        heads = db.query("SELECT * FROM artifact_heads")
        reviews = db.query("SELECT * FROM reviews ORDER BY seq ASC")
        submissions = db.query("SELECT * FROM submissions ORDER BY submitted_at_ms ASC")
        usage = db.query("SELECT * FROM usage_ledger ORDER BY id ASC")
        samples = db.query("SELECT * FROM metrics_samples ORDER BY id ASC")
        events_count = int(db.scalar("SELECT COUNT(*) FROM events") or 0)
        try:
            paused = json.loads(db.scalar("SELECT value_json FROM control_state WHERE key='paused'") or "null")
        except Exception:
            paused = None
        try:
            observed_peaks = json.loads(db.scalar("SELECT value_json FROM control_state WHERE key='observation_peaks'") or "null")
        except Exception:
            observed_peaks = None

        tasks_by_id = {str(t["id"]): t for t in tasks}
        latest_attempt: dict[str, dict[str, Any]] = {}
        for a in attempts:
            tid = str(a["task_id"])
            if tid not in latest_attempt or int(a["attempt_no"]) > int(latest_attempt[tid]["attempt_no"]):
                latest_attempt[tid] = a
        attempts_by_status: dict[str, int] = {}
        attempts_by_error: dict[str, int] = {}
        attempts_by_error_class: dict[str, int] = {}
        for a in attempts:
            st = str(a["status"])
            attempts_by_status[st] = attempts_by_status.get(st, 0) + 1
            if a.get("error_code"):
                attempts_by_error[str(a["error_code"])] = attempts_by_error.get(str(a["error_code"]), 0) + 1
            if a.get("error_class"):
                attempts_by_error_class[str(a["error_class"])] = attempts_by_error_class.get(str(a["error_class"]), 0) + 1

        tasks_by_status: dict[str, int] = {}
        tasks_by_type: dict[str, dict[str, int]] = {}
        tasks_by_role: dict[str, dict[str, int]] = {}
        for t in tasks:
            st = str(t["status"])
            tasks_by_status[st] = tasks_by_status.get(st, 0) + 1
            tasks_by_type.setdefault(str(t["task_type"]), {})[st] = tasks_by_type.setdefault(str(t["task_type"]), {}).get(st, 0) + 1
            tasks_by_role.setdefault(str(t["role"]), {})[st] = tasks_by_role.setdefault(str(t["role"]), {}).get(st, 0) + 1

        queue_waits: list[float] = []
        executions: list[float] = []
        ingests: list[float] = []
        refills: list[float] = []
        for a in attempts:
            t = tasks_by_id.get(str(a["task_id"]))
            if t is None:
                continue
            if a.get("started_at_ms") is not None:
                eligible = max(int(t["created_at_ms"]), int(t.get("not_before_ms") or 0))
                queue_waits.append(max(0.0, float(a["started_at_ms"] - eligible)))
            if a.get("started_at_ms") is not None and a.get("finished_executing_at_ms") is not None:
                executions.append(max(0.0, float(a["finished_executing_at_ms"] - a["started_at_ms"])))
            if a.get("finished_executing_at_ms") is not None and a.get("committed_at_ms") is not None:
                ingests.append(max(0.0, float(a["committed_at_ms"] - a["finished_executing_at_ms"])))
            if a.get("refill_latency_ms") is not None:
                refills.append(float(a["refill_latency_ms"]))

        usage_summary: dict[str, Any] = {}
        for source in ("reported", "estimated", "unavailable"):
            rows = [u for u in usage if str(u["source"]) == source]
            def s(key: str) -> int | None:
                vals = [u[key] for u in rows if u.get(key) is not None]
                return int(sum(vals)) if vals else (0 if source != "unavailable" else None)
            usage_summary[source] = {
                "rows": len(rows),
                "input_tokens": s("input_tokens"),
                "output_tokens": s("output_tokens"),
                "cache_read_tokens": s("cache_read_tokens"),
                "model_calls": s("model_calls"),
                "agent_starts": s("agent_starts"),
                "total_tokens": ((s("input_tokens") + s("output_tokens")) if len(rows) > 0 else None) if source != "unavailable" else None,
            }
        priced = [u for u in usage if int(u.get("pricing_configured") or 0) == 1 and u.get("cost_usd") is not None]
        cost_total = round(sum(float(u["cost_usd"]) for u in priced), 6) if priced else None
        reported_total = usage_summary["reported"]["total_tokens"]
        estimated_total = usage_summary["estimated"]["total_tokens"]
        effective = len(submissions)
        wall_ms_total = sum(int(u.get("wall_ms") or 0) for u in usage)
        wall_s = round(wall_ms_total / 1000.0, 3)

        review_by_gate: dict[str, dict[str, int]] = {}
        for r in reviews:
            gate = str(r["gate"])
            verdict = str(r["verdict"])
            review_by_gate.setdefault(gate, {})[verdict] = review_by_gate.setdefault(gate, {}).get(verdict, 0) + 1

        rework_succeeded = sum(1 for t in tasks if bool(t.get("is_rework")) and t["status"] == "succeeded")
        rework_total = sum(1 for t in tasks if bool(t.get("is_rework")))
        succeeded_total = int(tasks_by_status.get("succeeded", 0))

        conc = {
            "samples": len(samples),
            "configured_max_running": int(cfg.scheduler.max_running),
            "max_active_workers": max([int(s["active_workers"]) for s in samples], default=None),
            "max_db_running": max([int(s["db_running"]) for s in samples], default=None),
            "max_awaiting_ingest": max([int(s["awaiting_ingest"]) for s in samples], default=None),
            "max_inflight_model_calls": max([int(s["inflight_model_calls"]) for s in samples], default=None),
            "max_ready_pending": max([int(s["ready_pending"]) for s in samples], default=None),
            "observed_peaks": observed_peaks,
            "latest_sample": None,
            "inflight_model_calls_observable": bool(backend_caps) and all(bool(v.get("tracks_inflight_model_calls")) for v in backend_caps.values()),
            "note": "configured cap, DB running, active workers and in-flight model calls are sampled separately; DB running is never substituted for active workers.",
        }
        if samples:
            latest = samples[-1]
            conc["latest_sample"] = {
                "ts_ms": int(latest["ts_ms"]), "ts": to_iso(int(latest["ts_ms"])),
                "configured_max_running": int(latest["configured_max_running"]), "db_running": int(latest["db_running"]),
                "active_workers": int(latest["active_workers"]), "awaiting_ingest": int(latest["awaiting_ingest"]),
                "inflight_model_calls": int(latest["inflight_model_calls"]), "ready_pending": int(latest["ready_pending"]),
                "role_running": json.loads(latest["role_running_json"] or "{}"),
            }

        report: dict[str, Any] = {
            "report_version": 1,
            "generated_at_ms": now_ms(),
            "generated_at": to_iso(now_ms()),
            "runtime_dir": str(cfg.runtime_dir),
            "application": meta.get("application") or cfg.application,
            "config_hash": meta.get("config_hash") or cfg.config_hash,
            "schema_version": meta.get("schema_version"),
            "snapshot_mode": "private_file_copy; source DB/WAL/SHM are not opened by SQLite; with an active host this is a point-in-time approximation",
            "paused": paused,
            "supervisor": _read_json_file(cfg.state_dir / "supervisor.json"),
            "host": _read_json_file(cfg.state_dir / "host-heartbeat.json"),
            "tasks": {
                "total": len(tasks),
                "by_status": tasks_by_status,
                "by_type_status": tasks_by_type,
                "by_role_status": tasks_by_role,
                "attempts_total": len(attempts),
                "tasks_with_retries": sum(1 for t in tasks if int(t["attempts"]) > 1),
                "rework_tasks_total": rework_total,
                "rework_tasks_succeeded": rework_succeeded,
                "rework_rate": round(rework_succeeded / succeeded_total, 4) if succeeded_total else None,
                "failed_tasks": int(tasks_by_status.get("failed", 0)),
                "task_failure_rate": round(int(tasks_by_status.get("failed", 0)) / len(tasks), 4) if tasks else None,
            },
            "attempts": {
                "by_status": attempts_by_status,
                "by_error_code": attempts_by_error,
                "by_error_class": attempts_by_error_class,
                "retry_rate": round(max(0, len(attempts) - len(tasks)) / len(attempts), 4) if attempts else None,
            },
            "timings_ms": {
                "queue_wait_estimate": _stats(queue_waits),
                "execution": _stats(executions),
                "ingest_latency": _stats(ingests),
                "slot_refill_latency": _stats(refills),
                "workflow_wall_time_observed": _stats([float(max(int(t["updated_at_ms"]) for t in tasks) - min(int(t["created_at_ms"]) for t in tasks))]) if tasks else _stats([]),
            },
            "usage": {
                **usage_summary,
                "estimated_cost_usd": cost_total,
                "cost_note": "cost is reported only when a backend marks pricing configured; otherwise null",
                "wall_seconds_from_usage_rows": wall_s,
                "reported_total_tokens_per_effective_output": round(reported_total / effective, 2) if effective and reported_total is not None else None,
                "estimated_total_tokens_per_effective_output": round(estimated_total / effective, 2) if effective and estimated_total is not None else None,
                "worker_seconds_per_effective_output": round(wall_s / effective, 4) if effective else None,
                "effective_outputs_definition": "submissions accepted after all quality gates passed for an exact current artifact version",
            },
            "artifacts": {
                "logical_keys": len(heads),
                "versions": len(versions),
                "blobs_referenced": len({str(v["digest"]) for v in versions}),
                "reviews_total": len(reviews),
                "reviews_by_gate_verdict": review_by_gate,
                "submissions": len(submissions),
                "effective_outputs": effective,
            },
            "concurrency": conc,
            "events_count": events_count,
        }
        if include_critical_path:
            report["workflow_critical_path"] = _critical_path(tasks, deps, latest_attempt)
        if include_integrity:
            report["integrity"] = verify_runtime(cfg, db=db)
        return report
    finally:
        db.close()


def verify_runtime(cfg_or_path: ResolvedConfig | str | Path, *, db: ReadOnlyDB | None = None) -> dict[str, Any]:
    cfg = cfg_or_path if isinstance(cfg_or_path, ResolvedConfig) else load_config(cfg_or_path)
    own = db is None
    database = db or ReadOnlyDB(cfg.db_path)
    try:
        issues: list[str] = []
        integrity_rows = [str(r[list(r.keys())[0]]) for r in database.query("PRAGMA integrity_check")]
        fk_rows = database.query("PRAGMA foreign_key_check")
        if integrity_rows != ["ok"]:
            issues.append("sqlite integrity_check failed")
        if fk_rows:
            issues.append(f"foreign_key_check reported {len(fk_rows)} violations")
        # Immutability and state-machine triggers must exist.
        triggers = {str(r["name"]) for r in database.query("SELECT name FROM sqlite_master WHERE type='trigger'")}
        required_triggers = {"immutable_artifact_versions_u", "immutable_artifact_versions_d", "immutable_reviews_u", "immutable_reviews_d", "immutable_submissions_u", "tasks_status_transition"}
        missing_triggers = sorted(required_triggers - triggers)
        if missing_triggers:
            issues.append("missing triggers: " + ", ".join(missing_triggers))
        # Recompute every referenced blob digest from disk.
        art = ArtifactStore(cfg.runtime_dir, max_artifact_bytes=cfg.quality.max_artifact_bytes)
        blob_rows = database.query("SELECT digest, size_bytes FROM artifact_blobs ORDER BY digest")
        missing: list[str] = []
        corrupt: list[str] = []
        size_mismatch: list[str] = []
        bytes_checked = 0
        for row in blob_rows:
            digest = str(row["digest"])
            try:
                path = art.path_for(digest)
            except Exception:
                corrupt.append(digest)
                continue
            if not path.is_file():
                missing.append(digest)
                continue
            size = path.stat().st_size
            bytes_checked += size
            if size != int(row["size_bytes"]):
                size_mismatch.append(digest)
            if sha256_file(path) != digest:
                corrupt.append(digest)
        if missing:
            issues.append(f"{len(missing)} blob(s) missing")
        if corrupt:
            issues.append(f"{len(corrupt)} blob(s) corrupt")
        if size_mismatch:
            issues.append(f"{len(size_mismatch)} blob size mismatch(es)")
        referenced = {str(r["digest"]) for r in database.query("SELECT DISTINCT digest FROM artifact_versions")}
        registered = {str(r["digest"]) for r in blob_rows}
        if not referenced.issubset(registered):
            issues.append("artifact_versions references unregistered blobs")
        # Review digest columns must match their target version digest.
        bad_reviews = database.query(
            "SELECT COUNT(*) AS n FROM reviews r JOIN artifact_versions v ON v.id=r.artifact_version_id WHERE r.artifact_digest <> v.digest"
        )[0]["n"]
        if int(bad_reviews):
            issues.append(f"{bad_reviews} review(s) target a mismatched digest")
        bad_submissions = database.query(
            "SELECT COUNT(*) AS n FROM submissions s JOIN artifact_versions v ON v.id=s.artifact_version_id WHERE s.artifact_digest <> v.digest"
        )[0]["n"]
        if int(bad_submissions):
            issues.append(f"{bad_submissions} submission(s) reference a mismatched digest")
        heads_noncurrent = database.query(
            "SELECT COUNT(*) AS n FROM artifact_heads h LEFT JOIN artifact_versions v ON v.id=h.artifact_version_id WHERE v.id IS NULL"
        )[0]["n"]
        if int(heads_noncurrent):
            issues.append("artifact head references missing version")
        return {
            "ok": not issues,
            "issues": issues,
            "sqlite_integrity": integrity_rows,
            "foreign_key_violations": len(fk_rows),
            "triggers_missing": missing_triggers,
            "blobs_checked": len(blob_rows),
            "bytes_checked": bytes_checked,
            "missing_blobs": missing,
            "corrupt_blobs": corrupt,
            "size_mismatch_blobs": size_mismatch,
            "database": str(cfg.db_path),
            "checked_at_ms": now_ms(),
        }
    finally:
        if own:
            database.close()


def render_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# APR runtime report")
    lines.append("")
    lines.append(f"- Generated: {report.get('generated_at')}")
    lines.append(f"- Application: {report.get('application')}")
    lines.append(f"- Runtime directory: {report.get('runtime_dir')}")
    lines.append(f"- Config hash: {report.get('config_hash')}")
    paused = report.get("paused")
    lines.append(f"- Paused: {bool(paused and paused.get('paused'))}" + (f" ({paused.get('reason')})" if paused and paused.get('reason') else ""))
    sup = report.get("supervisor")
    if sup:
        lines.append(f"- Supervisor: phase={sup.get('phase')} epoch={sup.get('epoch')} consecutive_failures={sup.get('consecutive_failures')}")
    tasks = report["tasks"]
    lines.append("")
    lines.append("## Tasks and effective outputs")
    lines.append("")
    lines.append(f"- Tasks: {tasks['total']} | by status: {tasks['by_status']}")
    lines.append(f"- Attempts: {tasks['attempts_total']} | tasks with retries: {tasks['tasks_with_retries']} | retry rate: {report['attempts']['retry_rate']}")
    lines.append(f"- Rework tasks: {tasks['rework_tasks_succeeded']}/{tasks['rework_tasks_total']} succeeded | rework rate: {tasks['rework_rate']}")
    lines.append(f"- Failures by error class: {report['attempts']['by_error_class']}")
    lines.append(f"- Effective outputs (submissions): {report['artifacts']['effective_outputs']} | artifact versions: {report['artifacts']['versions']}")
    lines.append(f"- Reviews: {report['artifacts']['reviews_total']} | by gate/verdict: {report['artifacts']['reviews_by_gate_verdict']}")
    lines.append("")
    lines.append("## Timings (milliseconds)")
    lines.append("")
    lines.append("| Metric | n | avg | p50 | p95 | max |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for name, st in report["timings_ms"].items():
        lines.append(f"| {name} | {st['n']} | {st['avg']} | {st['p50']} | {st['p95']} | {st['max']} |")
    lines.append("")
    lines.append("## Usage and resource efficiency")
    lines.append("")
    usage = report["usage"]
    for source in ("reported", "estimated", "unavailable"):
        u = usage[source]
        lines.append(f"- {source}: rows={u['rows']} input={u['input_tokens']} output={u['output_tokens']} cache_read={u['cache_read_tokens']} model_calls={u['model_calls']} total={u['total_tokens']}")
    lines.append(f"- Reported tokens per effective output: {usage['reported_total_tokens_per_effective_output']}")
    lines.append(f"- Estimated tokens per effective output: {usage['estimated_total_tokens_per_effective_output']}")
    lines.append(f"- Worker seconds (usage rows) per effective output: {usage['worker_seconds_per_effective_output']}")
    lines.append(f"- Estimated cost (USD, only if configured): {usage['estimated_cost_usd']}")
    conc = report["concurrency"]
    lines.append("")
    lines.append("## Concurrency (sampled, distinct measures)")
    lines.append("")
    lines.append(f"- Configured max_running: {conc['configured_max_running']}")
    lines.append(f"- Observed max active workers: {conc['max_active_workers']} | max DB running: {conc['max_db_running']} | max awaiting ingest: {conc['max_awaiting_ingest']} | max ready pending: {conc['max_ready_pending']}")
    lines.append(f"- Observed max in-flight model calls: {conc['max_inflight_model_calls']} (observable: {conc['inflight_model_calls_observable']})")
    lines.append("")
    cp = report.get("workflow_critical_path")
    if cp:
        lines.append("## Workflow critical path")
        lines.append("")
        lines.append(f"- Available: {cp.get('available')} | total execution duration ms: {cp.get('total_duration_ms')}")
        lines.append(f"- Path: {' -> '.join(cp.get('critical_path_dedup_keys', []))}")
        lines.append("")
    integ = report.get("integrity")
    if integ:
        lines.append("## Integrity")
        lines.append("")
        lines.append(f"- OK: {integ.get('ok')} | issues: {integ.get('issues')} | blobs checked: {integ.get('blobs_checked')} ({integ.get('bytes_checked')} bytes)")
        lines.append("")
    return "\n".join(lines) + "\n"


def status_summary(cfg_or_path: ResolvedConfig | str | Path) -> dict[str, Any]:
    cfg = cfg_or_path if isinstance(cfg_or_path, ResolvedConfig) else load_config(cfg_or_path)
    if not cfg.db_path.is_file():
        return {"initialized": False, "runtime_dir": str(cfg.runtime_dir), "db_path": str(cfg.db_path), "configured_max_running": cfg.scheduler.max_running, "supervisor": _read_json_file(cfg.state_dir / "supervisor.json"), "host": _read_json_file(cfg.state_dir / "host-heartbeat.json")}
    db = ReadOnlyDB(cfg.db_path)
    try:
        by_status = {str(r["status"]): int(r["n"]) for r in db.query("SELECT status, COUNT(*) AS n FROM tasks GROUP BY status")}
        by_role: dict[str, dict[str, int]] = {}
        for r in db.query("SELECT role, status, COUNT(*) AS n FROM tasks GROUP BY role, status"):
            by_role.setdefault(str(r["role"]), {})[str(r["status"])] = int(r["n"])
        latest = db.query("SELECT * FROM metrics_samples ORDER BY id DESC LIMIT 1")
        latest_sample = None
        if latest:
            s = latest[0]
            latest_sample = {
                "ts_ms": int(s["ts_ms"]), "configured_max_running": int(s["configured_max_running"]), "db_running": int(s["db_running"]),
                "active_workers": int(s["active_workers"]), "awaiting_ingest": int(s["awaiting_ingest"]),
                "inflight_model_calls": int(s["inflight_model_calls"]), "ready_pending": int(s["ready_pending"]),
                "role_running": json.loads(s["role_running_json"] or "{}"),
            }
        try:
            paused = json.loads(db.scalar("SELECT value_json FROM control_state WHERE key='paused'") or "null")
        except Exception:
            paused = None
        return {
            "initialized": True,
            "runtime_dir": str(cfg.runtime_dir),
            "db_path": str(cfg.db_path),
            "paused": paused,
            "configured_max_running": cfg.scheduler.max_running,
            "task_counts": by_status,
            "task_counts_by_role": by_role,
            "submissions": int(db.scalar("SELECT COUNT(*) FROM submissions") or 0),
            "artifact_versions": int(db.scalar("SELECT COUNT(*) FROM artifact_versions") or 0),
            "reviews": int(db.scalar("SELECT COUNT(*) FROM reviews") or 0),
            "latest_sample": latest_sample,
            "supervisor": _read_json_file(cfg.state_dir / "supervisor.json"),
            "host": _read_json_file(cfg.state_dir / "host-heartbeat.json"),
            "controller_lock_marker_exists": (cfg.state_dir / "controller.lock").exists(),
        }
    finally:
        db.close()


def export_events(cfg_or_path: ResolvedConfig | str | Path, out_path: str | Path | None = None, *, since_id: int | None = None, kind: str | None = None) -> dict[str, Any]:
    cfg = cfg_or_path if isinstance(cfg_or_path, ResolvedConfig) else load_config(cfg_or_path)
    db = ReadOnlyDB(cfg.db_path)
    try:
        clauses: list[str] = []
        args: list[Any] = []
        if since_id is not None:
            clauses.append("id > ?")
            args.append(int(since_id))
        if kind:
            clauses.append("kind = ?")
            args.append(kind)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = db.query(f"SELECT * FROM events{where} ORDER BY id ASC", tuple(args))
    finally:
        db.close()
    lines: list[str] = []
    for r in rows:
        rec = {
            "ts_ms": int(r["ts_ms"]), "ts": to_iso(int(r["ts_ms"])), "kind": r["kind"],
            "workflow_id": r["workflow_id"], "task_id": r["task_id"], "attempt_id": r["attempt_id"],
            "role": r["role"], "data": json.loads(r["data_json"] or "{}"),
        }
        lines.append(json.dumps(rec, ensure_ascii=False, sort_keys=True))
    text = "\n".join(lines) + ("\n" if lines else "")
    if out_path:
        p = Path(out_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
    return {"count": len(lines), "out": str(Path(out_path).resolve()) if out_path else None, "events": rows if out_path is None else None}
