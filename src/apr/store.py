"""SQLite persistence layer for APR.

All state that defines production lives here: tasks, leased attempts, immutable
artifact metadata, review bindings, submissions, budgets, usage, events and
sampled concurrency observations. Artifact bytes live in the adjacent CAS.
"""
from __future__ import annotations

import json
import secrets
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable

from . import quality
from .errors import (
    ArtifactConflict,
    IdempotencyConflict,
    LeaseExpired,
    LeaseMismatch,
    NotFoundError,
    StateError,
    StorageUnavailableError,
    ValidationError,
)
from .model import QualityPolicy, TaskProposal, TaskView, Usage
from .util import Clock, canonical_json, hash_json, sha256_text

SCHEMA_VERSION = "1"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS control_state (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS budgets (
  budget_key TEXT PRIMARY KEY,
  max_input_tokens INTEGER,
  max_output_tokens INTEGER,
  max_total_tokens INTEGER,
  max_model_calls INTEGER,
  allow_estimated INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  workflow_id TEXT NOT NULL,
  dedup_key TEXT NOT NULL,
  task_type TEXT NOT NULL,
  role TEXT NOT NULL,
  backend TEXT NOT NULL,
  config_version TEXT NOT NULL,
  priority REAL NOT NULL DEFAULT 50,
  is_rework INTEGER NOT NULL DEFAULT 0,
  input_json TEXT NOT NULL,
  input_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending','running','succeeded','failed','cancelled','quarantined')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL CHECK(max_attempts >= 1),
  timeout_ms INTEGER NOT NULL CHECK(timeout_ms > 0),
  budget_key TEXT,
  estimated_tokens INTEGER NOT NULL DEFAULT 0,
  not_before_ms INTEGER NOT NULL DEFAULT 0,
  current_attempt_id TEXT,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  completed_at_ms INTEGER,
  error_code TEXT,
  error_class TEXT,
  error_message TEXT,
  result_json TEXT,
  result_hash TEXT,
  UNIQUE(workflow_id, dedup_key)
);
CREATE INDEX IF NOT EXISTS idx_tasks_claim ON tasks(status, role, not_before_ms, priority);
CREATE INDEX IF NOT EXISTS idx_tasks_workflow ON tasks(workflow_id, task_type, status);
CREATE INDEX IF NOT EXISTS idx_tasks_attempt ON tasks(current_attempt_id);
CREATE TABLE IF NOT EXISTS task_deps (
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on TEXT NOT NULL REFERENCES tasks(id),
  PRIMARY KEY(task_id, depends_on),
  CHECK(task_id <> depends_on)
);
CREATE TABLE IF NOT EXISTS task_attempts (
  id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(id),
  attempt_no INTEGER NOT NULL,
  worker_id TEXT NOT NULL,
  backend TEXT NOT NULL,
  lease_token_hash TEXT NOT NULL,
  result_nonce_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('running','succeeded','failed','timed_out','abandoned','cancelled')),
  claimed_at_ms INTEGER NOT NULL,
  started_at_ms INTEGER,
  finished_executing_at_ms INTEGER,
  committed_at_ms INTEGER,
  lease_expires_at_ms INTEGER NOT NULL,
  heartbeat_at_ms INTEGER,
  refill_latency_ms INTEGER,
  worker_pid INTEGER,
  error_code TEXT,
  error_class TEXT,
  error_message TEXT,
  diagnostics_json TEXT NOT NULL DEFAULT '{}',
  UNIQUE(task_id, attempt_no)
);
CREATE INDEX IF NOT EXISTS idx_attempts_running ON task_attempts(status, lease_expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_attempts_task ON task_attempts(task_id, attempt_no);
CREATE TABLE IF NOT EXISTS artifact_blobs (
  digest TEXT PRIMARY KEY,
  size_bytes INTEGER NOT NULL CHECK(size_bytes >= 0),
  created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS artifact_versions (
  id TEXT PRIMARY KEY,
  logical_key TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version >= 1),
  digest TEXT NOT NULL REFERENCES artifact_blobs(digest),
  kind TEXT NOT NULL,
  schema_version TEXT NOT NULL,
  media_type TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES tasks(id),
  attempt_id TEXT NOT NULL REFERENCES task_attempts(id),
  producer_role TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  UNIQUE(logical_key, version),
  UNIQUE(id, digest),
  UNIQUE(attempt_id, logical_key)
);
CREATE INDEX IF NOT EXISTS idx_versions_key ON artifact_versions(logical_key, version DESC);
CREATE TABLE IF NOT EXISTS artifact_heads (
  logical_key TEXT PRIMARY KEY,
  artifact_version_id TEXT NOT NULL REFERENCES artifact_versions(id),
  updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS task_artifact_inputs (
  task_id TEXT NOT NULL REFERENCES tasks(id),
  slot TEXT NOT NULL,
  artifact_version_id TEXT NOT NULL,
  digest TEXT NOT NULL,
  PRIMARY KEY(task_id, slot),
  FOREIGN KEY(artifact_version_id, digest) REFERENCES artifact_versions(id, digest)
);
CREATE TABLE IF NOT EXISTS reviews (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT UNIQUE NOT NULL,
  artifact_version_id TEXT NOT NULL,
  artifact_digest TEXT NOT NULL,
  gate TEXT NOT NULL,
  criteria_version TEXT NOT NULL,
  verdict TEXT NOT NULL CHECK(verdict IN ('pass','revise','fail')),
  findings_json TEXT NOT NULL DEFAULT '[]',
  reviewer_task_id TEXT NOT NULL REFERENCES tasks(id),
  reviewer_attempt_id TEXT NOT NULL REFERENCES task_attempts(id),
  reviewer_role TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  UNIQUE(reviewer_attempt_id, gate, artifact_version_id),
  FOREIGN KEY(artifact_version_id, artifact_digest) REFERENCES artifact_versions(id, digest)
);
CREATE INDEX IF NOT EXISTS idx_reviews_version ON reviews(artifact_version_id, gate, seq DESC);
CREATE TABLE IF NOT EXISTS submissions (
  id TEXT PRIMARY KEY,
  submission_key TEXT UNIQUE NOT NULL,
  logical_key TEXT NOT NULL,
  artifact_version_id TEXT UNIQUE NOT NULL,
  artifact_digest TEXT NOT NULL,
  policy_name TEXT NOT NULL,
  policy_version TEXT NOT NULL,
  submitted_at_ms INTEGER NOT NULL,
  FOREIGN KEY(artifact_version_id, artifact_digest) REFERENCES artifact_versions(id, digest)
);
CREATE INDEX IF NOT EXISTS idx_submissions_key ON submissions(logical_key, submitted_at_ms DESC);
CREATE TABLE IF NOT EXISTS usage_ledger (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT NOT NULL REFERENCES tasks(id),
  attempt_id TEXT NOT NULL UNIQUE REFERENCES task_attempts(id),
  role TEXT NOT NULL,
  recorded_at_ms INTEGER NOT NULL,
  source TEXT NOT NULL CHECK(source IN ('reported','estimated','unavailable')),
  input_tokens INTEGER,
  output_tokens INTEGER,
  cache_read_tokens INTEGER,
  model_calls INTEGER,
  agent_starts INTEGER,
  cost_usd REAL,
  pricing_configured INTEGER NOT NULL DEFAULT 0,
  wall_ms INTEGER,
  peak_rss_bytes INTEGER,
  cpu_ms REAL
);
CREATE INDEX IF NOT EXISTS idx_usage_task ON usage_ledger(task_id);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms INTEGER NOT NULL,
  kind TEXT NOT NULL,
  workflow_id TEXT,
  task_id TEXT,
  attempt_id TEXT,
  role TEXT,
  data_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind, id);
CREATE INDEX IF NOT EXISTS idx_events_task ON events(task_id, id);
CREATE TABLE IF NOT EXISTS metrics_samples (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms INTEGER NOT NULL,
  configured_max_running INTEGER NOT NULL,
  db_running INTEGER NOT NULL,
  active_workers INTEGER NOT NULL,
  awaiting_ingest INTEGER NOT NULL,
  inflight_model_calls INTEGER NOT NULL,
  ready_pending INTEGER NOT NULL,
  role_running_json TEXT NOT NULL DEFAULT '{}',
  process_rss_bytes INTEGER
);

CREATE TRIGGER IF NOT EXISTS tasks_status_transition BEFORE UPDATE OF status ON tasks
WHEN OLD.status <> NEW.status AND NOT (
  (OLD.status='pending' AND NEW.status IN ('running','cancelled')) OR
  (OLD.status='running' AND NEW.status IN ('succeeded','failed','pending','cancelled','quarantined')) OR
  (OLD.status='failed' AND NEW.status IN ('cancelled')) OR
  (OLD.status='quarantined' AND NEW.status IN ('cancelled'))
)
BEGIN SELECT RAISE(ABORT, 'illegal task state transition'); END;

CREATE TRIGGER IF NOT EXISTS immutable_artifact_versions_u BEFORE UPDATE ON artifact_versions
BEGIN SELECT RAISE(ABORT, 'immutable: artifact_versions'); END;
CREATE TRIGGER IF NOT EXISTS immutable_artifact_versions_d BEFORE DELETE ON artifact_versions
BEGIN SELECT RAISE(ABORT, 'immutable: artifact_versions'); END;
CREATE TRIGGER IF NOT EXISTS immutable_artifact_blobs_u BEFORE UPDATE ON artifact_blobs
BEGIN SELECT RAISE(ABORT, 'immutable: artifact_blobs'); END;
CREATE TRIGGER IF NOT EXISTS immutable_artifact_blobs_d BEFORE DELETE ON artifact_blobs
BEGIN SELECT RAISE(ABORT, 'immutable: artifact_blobs'); END;
CREATE TRIGGER IF NOT EXISTS immutable_reviews_u BEFORE UPDATE ON reviews
BEGIN SELECT RAISE(ABORT, 'immutable: reviews'); END;
CREATE TRIGGER IF NOT EXISTS immutable_reviews_d BEFORE DELETE ON reviews
BEGIN SELECT RAISE(ABORT, 'immutable: reviews'); END;
CREATE TRIGGER IF NOT EXISTS immutable_submissions_u BEFORE UPDATE ON submissions
BEGIN SELECT RAISE(ABORT, 'immutable: submissions'); END;
CREATE TRIGGER IF NOT EXISTS immutable_submissions_d BEFORE DELETE ON submissions
BEGIN SELECT RAISE(ABORT, 'immutable: submissions'); END;
CREATE TRIGGER IF NOT EXISTS immutable_usage_u BEFORE UPDATE ON usage_ledger
BEGIN SELECT RAISE(ABORT, 'immutable: usage_ledger'); END;
CREATE TRIGGER IF NOT EXISTS immutable_usage_d BEFORE DELETE ON usage_ledger
BEGIN SELECT RAISE(ABORT, 'immutable: usage_ledger'); END;
CREATE TRIGGER IF NOT EXISTS immutable_events_u BEFORE UPDATE ON events
BEGIN SELECT RAISE(ABORT, 'immutable: events'); END;
CREATE TRIGGER IF NOT EXISTS immutable_events_d BEFORE DELETE ON events
BEGIN SELECT RAISE(ABORT, 'immutable: events'); END;
"""


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def _row_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return None if row is None else dict(row)


class Store:
    def __init__(
        self,
        db_path: str | Path,
        *,
        clock: Clock | None = None,
        busy_timeout_ms: int = 250,
        busy_retry_ms: int = 1500,
    ):
        self.db_path = Path(db_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.clock = clock or Clock()
        self.busy_timeout_ms = int(busy_timeout_ms)
        self.busy_retry_ms = int(busy_retry_ms)
        self._init_schema()

    def now_ms(self) -> int:
        return self.clock.now_ms()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=max(0.05, self.busy_timeout_ms / 1000.0), isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = FULL")
        return conn

    def _with_busy_retry(self, fn: Callable[[], Any]):
        deadline = time.monotonic() + max(0.0, self.busy_retry_ms / 1000.0)
        while True:
            try:
                return fn()
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if "locked" not in msg and "busy" not in msg:
                    raise
                if time.monotonic() >= deadline:
                    raise StorageUnavailableError("DB_UNAVAILABLE", f"SQLite remained busy for {self.busy_retry_ms}ms: {exc}") from exc
                time.sleep(0.008)

    def _init_schema(self) -> None:
        def run() -> None:
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.executescript(SCHEMA_SQL)
                conn.execute("INSERT INTO meta(key,value) VALUES('schema_version',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (SCHEMA_VERSION,))
            finally:
                conn.close()

        self._with_busy_retry(run)

    def _read(self, fn: Callable[[sqlite3.Connection], Any]):
        def run():
            conn = self._connect()
            try:
                return fn(conn)
            finally:
                conn.close()

        return self._with_busy_retry(run)

    def _write(self, fn: Callable[[sqlite3.Connection], Any]):
        def run():
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    result = fn(conn)
                except BaseException:
                    try:
                        conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise
                conn.execute("COMMIT")
                return result
            finally:
                conn.close()

        return self._with_busy_retry(run)

    # ------------------------------------------------------------------ meta
    def get_meta(self, key: str, default: str | None = None) -> str | None:
        def run(conn):
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return None if row is None else str(row["value"])

        val = self._read(run)
        return default if val is None else val

    def set_meta(self, key: str, value: str) -> None:
        def run(conn):
            conn.execute("INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

        self._write(run)

    def get_control(self, key: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT value_json FROM control_state WHERE key=?", (key,)).fetchone()
            return None if row is None else json.loads(row["value_json"])

        return self._read(run)

    def set_control(self, key: str, value: dict[str, Any]) -> None:
        def run(conn):
            conn.execute(
                "INSERT INTO control_state(key,value_json,updated_at_ms) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at_ms=excluded.updated_at_ms",
                (key, canonical_json(value), self.now_ms()),
            )

        self._write(run)

    def is_paused(self) -> dict[str, Any] | None:
        val = self.get_control("paused")
        return val if val and val.get("paused") is True else None

    def set_pause(self, reason: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        value = {"paused": True, "reason": reason, "at_ms": self.now_ms(), **(extra or {})}

        def run(conn):
            conn.execute(
                "INSERT INTO control_state(key,value_json,updated_at_ms) VALUES('paused',?,?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at_ms=excluded.updated_at_ms",
                (canonical_json(value), self.now_ms()),
            )
            self._event(conn, "runtime.paused", data=value)

        self._write(run)
        return value

    def clear_pause(self) -> dict[str, Any]:
        value = {"paused": False, "at_ms": self.now_ms()}

        def run(conn):
            conn.execute(
                "INSERT INTO control_state(key,value_json,updated_at_ms) VALUES('paused',?,?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at_ms=excluded.updated_at_ms",
                (canonical_json(value), self.now_ms()),
            )
            self._event(conn, "runtime.resumed", data=value)

        self._write(run)
        return value

    # ------------------------------------------------------------------ events
    def _event(
        self,
        conn: sqlite3.Connection,
        kind: str,
        *,
        data: dict[str, Any] | None = None,
        task_id: str | None = None,
        attempt_id: str | None = None,
        role: str | None = None,
        workflow_id: str | None = None,
        ts_ms: int | None = None,
    ) -> None:
        conn.execute(
            "INSERT INTO events(ts_ms,kind,workflow_id,task_id,attempt_id,role,data_json) VALUES(?,?,?,?,?,?,?)",
            (ts_ms if ts_ms is not None else self.now_ms(), kind, workflow_id, task_id, attempt_id, role, canonical_json(data or {})),
        )

    def emit_event(self, kind: str, **kwargs: Any) -> None:
        self._write(lambda conn: self._event(conn, kind, **kwargs))

    def list_events(self, *, since_id: int | None = None, kind: str | None = None, limit: int = 1000, newest_first: bool = False) -> list[dict[str, Any]]:
        def run(conn):
            clauses: list[str] = []
            args: list[Any] = []
            if since_id is not None:
                clauses.append("id > ?")
                args.append(int(since_id))
            if kind:
                clauses.append("kind = ?")
                args.append(kind)
            where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
            order = "DESC" if newest_first else "ASC"
            rows = conn.execute(f"SELECT * FROM events{where} ORDER BY id {order} LIMIT ?", (*args, int(limit))).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["data"] = json.loads(d.pop("data_json") or "{}")
                out.append(d)
            return out

        return self._read(run)

    # ------------------------------------------------------------------ budgets
    def set_budget(self, budget_key: str, policy: dict[str, Any]) -> None:
        clean = {}
        for k in ("max_input_tokens", "max_output_tokens", "max_total_tokens", "max_model_calls"):
            if policy.get(k) is not None:
                val = policy[k]
                if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                    raise ValidationError("INVALID_BUDGET", f"{k} must be a non-negative integer")
                clean[k] = val
        allow_estimated = bool(policy.get("allow_estimated", False))

        def run(conn):
            conn.execute(
                """INSERT INTO budgets(budget_key,max_input_tokens,max_output_tokens,max_total_tokens,max_model_calls,allow_estimated,updated_at_ms)
                   VALUES(?,?,?,?,?,?,?)
                   ON CONFLICT(budget_key) DO UPDATE SET max_input_tokens=excluded.max_input_tokens, max_output_tokens=excluded.max_output_tokens,
                   max_total_tokens=excluded.max_total_tokens, max_model_calls=excluded.max_model_calls, allow_estimated=excluded.allow_estimated,
                   updated_at_ms=excluded.updated_at_ms""",
                (
                    budget_key,
                    clean.get("max_input_tokens"),
                    clean.get("max_output_tokens"),
                    clean.get("max_total_tokens"),
                    clean.get("max_model_calls"),
                    1 if allow_estimated else 0,
                    self.now_ms(),
                ),
            )

        self._write(run)

    def get_budget(self, budget_key: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT * FROM budgets WHERE budget_key=?", (budget_key,)).fetchone()
            return _row_dict(row)

        return self._read(run)

    # ------------------------------------------------------------------ task views
    @staticmethod
    def _task_view(row: sqlite3.Row | dict[str, Any]) -> TaskView:
        d = dict(row)
        return TaskView(
            id=d["id"],
            workflow_id=d["workflow_id"],
            dedup_key=d["dedup_key"],
            task_type=d["task_type"],
            role=d["role"],
            backend=d["backend"],
            status=d["status"],
            attempts=int(d["attempts"]),
            max_attempts=int(d["max_attempts"]),
            priority=float(d["priority"]),
            input=json.loads(d["input_json"] or "{}"),
            input_hash=d["input_hash"],
            created_at_ms=int(d["created_at_ms"]),
            updated_at_ms=int(d["updated_at_ms"]),
            completed_at_ms=d["completed_at_ms"],
            not_before_ms=int(d["not_before_ms"]),
            is_rework=bool(d["is_rework"]),
            error_code=d["error_code"],
            error_class=d["error_class"],
            error_message=d["error_message"],
        )

    @staticmethod
    def task_dict(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
        d = dict(row)
        for key in ("input_json", "result_json"):
            if key in d:
                value = d.pop(key)
                d[key[:-5]] = None if value is None else json.loads(value)
        if "is_rework" in d:
            d["is_rework"] = bool(d["is_rework"])
        return d

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            return None if row is None else self.task_dict(row)

        return self._read(run)

    def get_task_by_key(self, workflow_id: str, dedup_key: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT * FROM tasks WHERE workflow_id=? AND dedup_key=?", (workflow_id, dedup_key)).fetchone()
            return None if row is None else self.task_dict(row)

        return self._read(run)

    def list_tasks(
        self,
        *,
        workflow_id: str | None = None,
        status: str | None = None,
        statuses: Iterable[str] | None = None,
        task_type: str | None = None,
        role: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        def run(conn):
            clauses: list[str] = []
            args: list[Any] = []
            if workflow_id is not None:
                clauses.append("workflow_id=?")
                args.append(workflow_id)
            if status is not None:
                clauses.append("status=?")
                args.append(status)
            if statuses is not None:
                items = list(statuses)
                if items:
                    clauses.append(f"status IN ({','.join('?' * len(items))})")
                    args.extend(items)
            if task_type is not None:
                clauses.append("task_type=?")
                args.append(task_type)
            if role is not None:
                clauses.append("role=?")
                args.append(role)
            where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
            sql = f"SELECT * FROM tasks{where} ORDER BY created_at_ms ASC, id ASC"
            if limit is not None:
                sql += " LIMIT ?"
                args.append(int(limit))
            return [self.task_dict(r) for r in conn.execute(sql, args).fetchall()]

        return self._read(run)

    def task_dependencies(self, task_id: str) -> list[str]:
        def run(conn):
            return [str(r["depends_on"]) for r in conn.execute("SELECT depends_on FROM task_deps WHERE task_id=? ORDER BY depends_on", (task_id,)).fetchall()]

        return self._read(run)

    def task_dependency_keys(self, task_id: str) -> list[str]:
        def run(conn):
            rows = conn.execute(
                "SELECT d.depends_on, t.dedup_key FROM task_deps d JOIN tasks t ON t.id=d.depends_on WHERE d.task_id=? ORDER BY d.depends_on",
                (task_id,),
            ).fetchall()
            return [str(r["dedup_key"]) for r in rows]

        return self._read(run)

    def task_input_artifacts(self, task_id: str) -> list[dict[str, Any]]:
        def run(conn):
            rows = conn.execute(
                """SELECT i.slot, i.artifact_version_id, i.digest, v.logical_key, v.version, v.kind, v.schema_version,
                          v.media_type, v.metadata_json, b.size_bytes
                   FROM task_artifact_inputs i
                   JOIN artifact_versions v ON v.id=i.artifact_version_id
                   JOIN artifact_blobs b ON b.digest=v.digest
                   WHERE i.task_id=? ORDER BY i.slot""",
                (task_id,),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                meta = json.loads(d.pop("metadata_json") or "{}")
                out.append(
                    {
                        "name": d["slot"],
                        "logical_key": d["logical_key"],
                        "artifact_version_id": d["artifact_version_id"],
                        "digest": d["digest"],
                        "version": int(d["version"]),
                        "kind": d["kind"],
                        "schema_version": d["schema_version"],
                        "media_type": d["media_type"],
                        "metadata": meta,
                        "size_bytes": int(d["size_bytes"]),
                    }
                )
            return out

        return self._read(run)

    # ------------------------------------------------------------------ planning
    @staticmethod
    def _coerce_proposal(p: TaskProposal | dict[str, Any]) -> dict[str, Any]:
        if isinstance(p, TaskProposal):
            d = {
                "dedup_key": p.dedup_key,
                "task_type": p.task_type,
                "role": p.role,
                "backend": p.backend,
                "input": p.input,
                "depends_on": list(p.depends_on),
                "input_artifacts": list(p.input_artifacts),
                "priority": p.priority,
                "max_attempts": p.max_attempts,
                "timeout_ms": p.timeout_ms,
                "budget_key": p.budget_key,
                "estimated_tokens": p.estimated_tokens,
                "is_rework": p.is_rework,
            }
        elif isinstance(p, dict):
            d = dict(p)
        else:
            raise ValidationError("INVALID_TASK", "task proposal must be TaskProposal or dict")
        for key in ("dedup_key", "task_type", "role", "backend"):
            if not isinstance(d.get(key), str) or not d[key].strip():
                raise ValidationError("INVALID_TASK", f"proposal.{key} must be a non-empty string")
        d["input"] = d.get("input") if d.get("input") is not None else {}
        if not isinstance(d["input"], dict):
            raise ValidationError("INVALID_TASK", "proposal.input must be a JSON object")
        try:
            canonical_json(d["input"])
        except Exception as exc:
            raise ValidationError("INVALID_TASK", f"proposal.input is not JSON serializable: {exc}") from exc
        deps = d.get("depends_on") or []
        if not isinstance(deps, list) or any(not isinstance(x, str) or not x for x in deps):
            raise ValidationError("INVALID_TASK", "depends_on must be a list of non-empty dedup keys")
        d["depends_on"] = list(dict.fromkeys(deps))
        if d["dedup_key"] in d["depends_on"]:
            raise ValidationError("DEPENDENCY_CYCLE", f"task {d['dedup_key']!r} cannot depend on itself")
        arts = d.get("input_artifacts") or []
        if not isinstance(arts, list):
            raise ValidationError("INVALID_TASK", "input_artifacts must be a list")
        normalized_arts: list[dict[str, Any]] = []
        names: set[str] = set()
        for i, a in enumerate(arts):
            if not isinstance(a, dict) or not isinstance(a.get("version_id"), str) or not a["version_id"]:
                raise ValidationError("INVALID_TASK", f"input_artifacts[{i}] requires version_id")
            name = str(a.get("name") or f"artifact_{i}")
            if not name or len(name) > 80 or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-" for c in name):
                raise ValidationError("INVALID_TASK", f"invalid input artifact name: {name!r}")
            if name in names:
                raise ValidationError("INVALID_TASK", f"duplicate input artifact name {name!r}")
            names.add(name)
            digest = a.get("digest")
            if digest is not None and (not isinstance(digest, str) or len(digest) != 64):
                raise ValidationError("INVALID_TASK", "input artifact digest must be a 64-char sha256 if provided")
            normalized_arts.append({"name": name, "version_id": a["version_id"], "digest": digest})
        d["input_artifacts"] = normalized_arts
        priority = d.get("priority", 50)
        if isinstance(priority, bool) or not isinstance(priority, (int, float)):
            raise ValidationError("INVALID_TASK", "priority must be numeric")
        d["priority"] = float(priority)
        defaults = {"max_attempts": 3, "timeout_ms": 60_000, "estimated_tokens": 0}
        for key, minimum in (("max_attempts", 1), ("timeout_ms", 1), ("estimated_tokens", 0)):
            val = d.get(key, defaults[key])
            if isinstance(val, bool) or not isinstance(val, int) or val < minimum:
                raise ValidationError("INVALID_TASK", f"{key} must be an integer >= {minimum}")
            d[key] = val
        d["budget_key"] = d.get("budget_key") or None
        d["is_rework"] = bool(d.get("is_rework", False))
        return d

    def apply_plan(
        self,
        workflow_id: str,
        config_version: str,
        proposals: list[TaskProposal | dict[str, Any]],
        *,
        role_wip_limits: dict[str, int] | None = None,
        max_pending: int | None = None,
    ) -> dict[str, Any]:
        """Atomically enqueue idempotent proposals, enforcing WIP backpressure."""
        role_wip_limits = role_wip_limits or {}
        normalized = [self._coerce_proposal(p) for p in proposals]
        if not normalized:
            return {"created": [], "skipped": [], "existing": [], "tasks": {}}
        keys = [p["dedup_key"] for p in normalized]
        if len(keys) != len(set(keys)):
            raise ValidationError("DUPLICATE_PROPOSAL_KEY", "planner returned multiple proposals with the same dedup_key")
        now = self.now_ms()

        def run(conn):
            existing_rows = conn.execute("SELECT * FROM tasks WHERE workflow_id=?", (workflow_id,)).fetchall()
            existing_by_key = {str(r["dedup_key"]): dict(r) for r in existing_rows}
            resolved: dict[str, dict[str, Any]] = {}
            for p in normalized:
                arts: list[dict[str, str]] = []
                for a in p["input_artifacts"]:
                    row = conn.execute("SELECT id, digest FROM artifact_versions WHERE id=?", (a["version_id"],)).fetchone()
                    if row is None:
                        raise NotFoundError("ARTIFACT_INPUT_NOT_FOUND", f"task {p['dedup_key']} references missing artifact version {a['version_id']}")
                    if a["digest"] is not None and a["digest"] != row["digest"]:
                        raise ValidationError("ARTIFACT_DIGEST_MISMATCH", f"task {p['dedup_key']} expected digest {a['digest']} but version has {row['digest']}")
                    arts.append({"name": a["name"], "version_id": row["id"], "digest": row["digest"]})
                p = dict(p)
                p["input_artifacts_resolved"] = arts
                payload = {
                    "task_type": p["task_type"],
                    "role": p["role"],
                    "backend": p["backend"],
                    "config_version": config_version,
                    "input": p["input"],
                    "input_artifacts": arts,
                    "depends_on": sorted(p["depends_on"]),
                    "max_attempts": p["max_attempts"],
                    "timeout_ms": p["timeout_ms"],
                    "budget_key": p["budget_key"],
                    "is_rework": p["is_rework"],
                }
                p["input_hash"] = hash_json(payload)
                resolved[p["dedup_key"]] = p

            mapping: dict[str, str] = {}
            existing_keys: list[str] = []
            created_keys: list[str] = []
            skipped: list[dict[str, str]] = []
            for p in normalized:
                key = p["dedup_key"]
                if key in existing_by_key:
                    ex = existing_by_key[key]
                    if ex["input_hash"] != resolved[key]["input_hash"]:
                        raise IdempotencyConflict(
                            "IDEMPOTENCY_CONFLICT",
                            f"dedup_key {workflow_id}/{key} already exists with a different definition; version the key when definitions change",
                        )
                    mapping[key] = str(ex["id"])
                    existing_keys.append(key)

            outstanding_by_role: dict[str, int] = {}
            pending_count = 0
            for r in existing_rows:
                st = str(r["status"])
                role = str(r["role"])
                if st in ("pending", "running"):
                    outstanding_by_role[role] = outstanding_by_role.get(role, 0) + 1
                if st == "pending":
                    pending_count += 1
            skip_reason: dict[str, str] = {}
            for p in normalized:
                key = p["dedup_key"]
                if key in existing_by_key:
                    continue
                role = p["role"]
                limit = role_wip_limits.get(role)
                if limit is not None and outstanding_by_role.get(role, 0) >= limit:
                    skip_reason[key] = f"role_wip:{role}"
                    continue
                if max_pending is not None and pending_count >= max_pending:
                    skip_reason[key] = "max_pending"
                    continue
                outstanding_by_role[role] = outstanding_by_role.get(role, 0) + 1
                pending_count += 1
            changed = True
            while changed:
                changed = False
                for p in normalized:
                    key = p["dedup_key"]
                    if key in existing_by_key or key in skip_reason:
                        continue
                    for dep in p["depends_on"]:
                        if dep in skip_reason:
                            skip_reason[key] = f"dependency_throttled:{dep}"
                            changed = True
                            break
            for key, reason in skip_reason.items():
                skipped.append({"key": key, "reason": reason})

            new_by_key = {p["dedup_key"]: resolved[p["dedup_key"]] for p in normalized if p["dedup_key"] not in existing_by_key and p["dedup_key"] not in skip_reason}
            for key, p in new_by_key.items():
                for dep in p["depends_on"]:
                    if dep not in existing_by_key and dep not in new_by_key:
                        if dep in skip_reason:
                            continue
                        raise NotFoundError("DEPENDENCY_NOT_FOUND", f"task {key} depends on unknown key {dep}")
            state: dict[str, int] = {}

            def visit(key: str, trail: list[str]) -> None:
                if state.get(key) == 2:
                    return
                if state.get(key) == 1:
                    raise ValidationError("DEPENDENCY_CYCLE", "dependency cycle: " + " -> ".join(trail + [key]))
                state[key] = 1
                for dep in new_by_key[key]["depends_on"]:
                    if dep in new_by_key:
                        visit(dep, trail + [key])
                state[key] = 2

            for key in new_by_key:
                visit(key, [])

            for key, p in new_by_key.items():
                task_id = _new_id("t")
                mapping[key] = task_id
                created_keys.append(key)
                conn.execute(
                    """INSERT INTO tasks(id,workflow_id,dedup_key,task_type,role,backend,config_version,priority,is_rework,
                       input_json,input_hash,status,attempts,max_attempts,timeout_ms,budget_key,estimated_tokens,not_before_ms,
                       created_at_ms,updated_at_ms)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,'pending',0,?,?,?,?,?,?,?)""",
                    (
                        task_id,
                        workflow_id,
                        key,
                        p["task_type"],
                        p["role"],
                        p["backend"],
                        config_version,
                        p["priority"],
                        1 if p["is_rework"] else 0,
                        canonical_json(p["input"]),
                        p["input_hash"],
                        p["max_attempts"],
                        p["timeout_ms"],
                        p["budget_key"],
                        p["estimated_tokens"],
                        now,
                        now,
                        now,
                    ),
                )
                for art in p["input_artifacts_resolved"]:
                    conn.execute(
                        "INSERT INTO task_artifact_inputs(task_id,slot,artifact_version_id,digest) VALUES(?,?,?,?)",
                        (task_id, art["name"], art["version_id"], art["digest"]),
                    )
                self._event(
                    conn,
                    "task.enqueued",
                    task_id=task_id,
                    role=p["role"],
                    workflow_id=workflow_id,
                    ts_ms=now,
                    data={
                        "dedup_key": key,
                        "task_type": p["task_type"],
                        "backend": p["backend"],
                        "priority": p["priority"],
                        "is_rework": p["is_rework"],
                        "attempts": 0,
                    },
                )
            for key, p in new_by_key.items():
                task_id = mapping[key]
                dep_names: list[str] = []
                for dep in p["depends_on"]:
                    dep_id = mapping.get(dep) or (str(existing_by_key[dep]["id"]) if dep in existing_by_key else None)
                    if dep_id is None:
                        raise NotFoundError("DEPENDENCY_NOT_FOUND", f"task {key} depends on unknown key {dep}")
                    conn.execute("INSERT OR IGNORE INTO task_deps(task_id,depends_on) VALUES(?,?)", (task_id, dep_id))
                    dep_names.append(dep)
                count = conn.execute("SELECT COUNT(*) AS n FROM task_deps WHERE task_id=?", (task_id,)).fetchone()["n"]
                if count != len(dep_names):
                    raise StateError("DEPENDENCY_STORAGE_MISMATCH", f"task {key} dependency count mismatch")
            for s in skipped:
                self._event(conn, "plan.throttled", workflow_id=workflow_id, ts_ms=now, data=s)
            return {"created": created_keys, "skipped": skipped, "existing": existing_keys, "tasks": mapping}

        return self._write(run)

    def task_plan_counts(self) -> dict[str, Any]:
        def run(conn):
            by_status = {str(r["status"]): int(r["n"]) for r in conn.execute("SELECT status, COUNT(*) AS n FROM tasks GROUP BY status").fetchall()}
            by_role: dict[str, dict[str, int]] = {}
            for r in conn.execute("SELECT role, status, COUNT(*) AS n FROM tasks GROUP BY role, status").fetchall():
                by_role.setdefault(str(r["role"]), {})[str(r["status"])] = int(r["n"])
            return {"by_status": by_status, "by_role": by_role}

        return self._read(run)

    # ------------------------------------------------------------------ claims / leases
    def _usage_projection(self, conn: sqlite3.Connection, budget_key: str) -> dict[str, Any]:
        task_rows = conn.execute("SELECT id FROM tasks WHERE budget_key=?", (budget_key,)).fetchall()
        ids = {str(r["id"]) for r in task_rows}
        rows = [r for r in conn.execute("SELECT * FROM usage_ledger").fetchall() if str(r["task_id"]) in ids]
        out = {"input": 0, "output": 0, "total": 0, "model_calls": 0, "unobservable": 0}
        for r in rows:
            if str(r["source"]) == "reported":
                inp = int(r["input_tokens"] or 0)
                outp = int(r["output_tokens"] or 0)
                out["input"] += inp
                out["output"] += outp
                out["total"] += inp + outp
                out["model_calls"] += int(r["model_calls"] or 0)
            else:
                out["unobservable"] += 1
        return out

    def _budget_check(self, conn: sqlite3.Connection, task: dict[str, Any], now: int) -> tuple[bool, str | None]:
        budget_key = task.get("budget_key")
        if not budget_key:
            return True, None
        b = conn.execute("SELECT * FROM budgets WHERE budget_key=?", (budget_key,)).fetchone()
        if b is None:
            return True, None
        usage = self._usage_projection(conn, budget_key)
        has_limits = any(b[k] is not None for k in ("max_input_tokens", "max_output_tokens", "max_total_tokens", "max_model_calls"))
        if not has_limits:
            return True, None
        if usage["unobservable"] > 0:
            if not bool(b["allow_estimated"]):
                return False, "budget:usage_unobservable"
            rows = conn.execute(
                "SELECT t.estimated_tokens AS e FROM usage_ledger u JOIN tasks t ON t.id=u.task_id WHERE t.budget_key=? AND u.source <> 'reported'",
                (budget_key,),
            ).fetchall()
            for r in rows:
                usage["total"] += int(r["e"] or 0)
        est = int(task.get("estimated_tokens") or 0)
        if b["max_input_tokens"] is not None and usage["input"] + est > int(b["max_input_tokens"]):
            return False, "budget:input_tokens"
        if b["max_output_tokens"] is not None and usage["output"] + est > int(b["max_output_tokens"]):
            return False, "budget:output_tokens"
        if b["max_total_tokens"] is not None and usage["total"] + est > int(b["max_total_tokens"]):
            return False, "budget:total_tokens"
        if b["max_model_calls"] is not None and usage["model_calls"] >= int(b["max_model_calls"]):
            return False, "budget:model_calls"
        return True, None

    def _ready_rows(self, conn: sqlite3.Connection, now: int) -> list[dict[str, Any]]:
        rows = conn.execute(
            """SELECT t.* FROM tasks t
               WHERE t.status='pending' AND t.not_before_ms <= ?
                 AND NOT EXISTS (
                   SELECT 1 FROM task_deps d JOIN tasks p ON p.id=d.depends_on
                   WHERE d.task_id=t.id AND p.status <> 'succeeded'
                 )""",
            (now,),
        ).fetchall()
        return [self.task_dict(r) for r in rows]

    def _recover_expired_tx(self, conn: sqlite3.Connection, now: int) -> list[dict[str, Any]]:
        rows = conn.execute(
            """SELECT a.*, t.role AS t_role, t.workflow_id AS t_workflow_id
               FROM task_attempts a JOIN tasks t ON t.id=a.task_id
               WHERE a.status='running' AND a.lease_expires_at_ms <= ?
                 AND t.status='running' AND t.current_attempt_id=a.id""",
            (now,),
        ).fetchall()
        expired = [dict(r) for r in rows]
        for a in expired:
            self._abandon_attempt_tx(conn, a, now)
        return expired

    def _abandon_attempt_tx(self, conn: sqlite3.Connection, a: dict[str, Any], now: int, error_code: str = "LEASE_EXPIRED") -> None:
        conn.execute(
            "UPDATE task_attempts SET status='abandoned', error_code=?, error_class='lease', error_message=?, committed_at_ms=? WHERE id=? AND status='running'",
            (error_code, "worker lease expired without a committed result", now, a["id"]),
        )
        task = dict(conn.execute("SELECT * FROM tasks WHERE id=?", (a["task_id"],)).fetchone())
        if task["status"] != "running" or task["current_attempt_id"] != a["id"]:
            return
        exhausted = int(task["attempts"]) >= int(task["max_attempts"])
        if exhausted:
            conn.execute(
                """UPDATE tasks SET status='failed', current_attempt_id=NULL, error_code=?, error_class='lease', error_message=?,
                   completed_at_ms=?, updated_at_ms=? WHERE id=?""",
                (error_code, "worker lease expired and attempts are exhausted", now, now, task["id"]),
            )
            event_kind = "task.failed"
        else:
            conn.execute(
                """UPDATE tasks SET status='pending', current_attempt_id=NULL, error_code=?, error_class='lease', error_message=?,
                   not_before_ms=?, updated_at_ms=? WHERE id=?""",
                (error_code, "worker lease expired; task requeued", now, now, task["id"]),
            )
            event_kind = "task.requeued"
        self._record_unavailable_usage_tx(conn, task, a, now, wall_ms=None)
        self._event(
            conn, "task.lease_expired", task_id=task["id"], attempt_id=a["id"], role=task["role"], workflow_id=task["workflow_id"], ts_ms=now,
            data={"attempts": int(task["attempts"]), "max_attempts": int(task["max_attempts"]), "exhausted": exhausted},
        )
        self._event(
            conn, event_kind, task_id=task["id"], attempt_id=a["id"], role=task["role"], workflow_id=task["workflow_id"], ts_ms=now,
            data={"error_code": error_code, "attempts": int(task["attempts"])},
        )

    def list_expired_attempts(self, now: int | None = None) -> list[dict[str, Any]]:
        now = self.now_ms() if now is None else now

        def run(conn):
            rows = conn.execute(
                """SELECT a.*, t.role AS t_role, t.task_type AS t_task_type, t.workflow_id AS t_workflow_id,
                          t.attempts AS t_attempts, t.max_attempts AS t_max_attempts
                   FROM task_attempts a JOIN tasks t ON t.id=a.task_id
                   WHERE a.status='running' AND a.lease_expires_at_ms <= ?
                     AND t.status='running' AND t.current_attempt_id=a.id""",
                (now,),
            ).fetchall()
            return [dict(r) for r in rows]

        return self._read(run)

    def abandon_expired_attempt(self, attempt_id: str, now: int | None = None) -> bool:
        now = self.now_ms() if now is None else now

        def run(conn):
            row = conn.execute("SELECT * FROM task_attempts WHERE id=? AND status='running' AND lease_expires_at_ms <= ?", (attempt_id, now)).fetchone()
            if row is None:
                return False
            task = conn.execute("SELECT * FROM tasks WHERE id=?", (row["task_id"],)).fetchone()
            if task is None or task["status"] != "running" or task["current_attempt_id"] != attempt_id:
                return False
            self._abandon_attempt_tx(conn, dict(row), now)
            return True

        return self._write(run)

    def recover_expired(self, now: int | None = None) -> list[dict[str, Any]]:
        now = self.now_ms() if now is None else now
        return self._write(lambda conn: self._recover_expired_tx(conn, now))

    def claim_next(
        self,
        worker_id: str,
        *,
        max_running: int,
        role_limits: dict[str, int] | None = None,
        upstream_guards: Iterable[dict[str, Any]] | tuple[dict[str, Any], ...] = (),
        aging_per_second: float = 1.0,
        aging_cap: float = 100.0,
        lease_ms: int = 10_000,
        reporting_backends: set[str] | None = None,
        now_ms: int | None = None,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Atomically recover expired leases, choose the best ready task and lease it."""
        role_limits = role_limits or {}
        now = self.now_ms() if now_ms is None else int(now_ms)

        def run(conn):
            self._recover_expired_tx(conn, now)
            paused = conn.execute("SELECT value_json FROM control_state WHERE key='paused'").fetchone()
            if paused and json.loads(paused["value_json"]).get("paused") is True:
                return None, "paused"
            running_rows = conn.execute("SELECT * FROM tasks WHERE status='running'").fetchall()
            if len(running_rows) >= max_running:
                return None, "concurrency:global"
            running_by_role: dict[str, int] = {}
            for r in running_rows:
                running_by_role[r["role"]] = running_by_role.get(r["role"], 0) + 1
            ready = self._ready_rows(conn, now)
            if not ready:
                blocked_count = conn.execute(
                    """SELECT COUNT(*) AS n FROM tasks t WHERE t.status='pending' AND EXISTS (
                         SELECT 1 FROM task_deps d JOIN tasks p ON p.id=d.depends_on WHERE d.task_id=t.id AND p.status IN ('failed','cancelled','quarantined'))"""
                ).fetchone()["n"]
                return None, ("dependency:failed" if blocked_count else "queue:empty")
            ready_by_role: dict[str, int] = {}
            for t in ready:
                ready_by_role[t["role"]] = ready_by_role.get(t["role"], 0) + 1
            guards = list(upstream_guards)
            last_reason = "no_eligible_task"
            seen_reasons: list[str] = []
            candidates: list[tuple[float, int, str, dict[str, Any]]] = []
            for t in ready:
                role = t["role"]
                role_limit = role_limits.get(role)
                if role_limit is not None and running_by_role.get(role, 0) >= role_limit:
                    last_reason = f"concurrency:role:{role}"
                    continue
                blocked_guard = None
                for g in guards:
                    if g["upstream_role"] == role and ready_by_role.get(g["downstream_role"], 0) >= int(g["max_downstream_ready"]):
                        blocked_guard = f"upstream_guard:{role}->{g['downstream_role']}"
                        break
                if blocked_guard:
                    last_reason = blocked_guard
                    seen_reasons.append(blocked_guard)
                    continue
                ok, why = self._budget_check(conn, t, now)
                if not ok:
                    last_reason = why or "budget"
                    seen_reasons.append(last_reason)
                    continue
                waiting_s = max(0.0, (now - int(t["created_at_ms"])) / 1000.0)
                effective = float(t["priority"]) + min(float(aging_cap), waiting_s * float(aging_per_second))
                candidates.append((effective, int(t["created_at_ms"]), str(t["id"]), t))
            if not candidates:
                for r in reversed(seen_reasons):
                    if r.startswith("upstream_guard:"):
                        return None, r
                return None, last_reason
            candidates.sort(key=lambda c: (-c[0], c[1], c[2]))
            chosen = candidates[0][3]
            attempt_no = int(chosen["attempts"]) + 1
            attempt_id = _new_id("a")
            token = secrets.token_urlsafe(32)
            nonce = secrets.token_urlsafe(32)
            lease_expires = now + int(lease_ms)
            changed = conn.execute(
                "UPDATE tasks SET status='running', attempts=?, current_attempt_id=?, updated_at_ms=? WHERE id=? AND status='pending'",
                (attempt_no, attempt_id, now, chosen["id"]),
            )
            if changed.rowcount != 1:
                raise StateError("CLAIM_RACE", "task was not pending at claim update")
            conn.execute(
                """INSERT INTO task_attempts(id,task_id,attempt_no,worker_id,backend,lease_token_hash,result_nonce_hash,status,
                   claimed_at_ms,lease_expires_at_ms) VALUES(?,?,?,?,?,?,?,'running',?,?)""",
                (
                    attempt_id, chosen["id"], attempt_no, worker_id, chosen["backend"],
                    sha256_text(token), sha256_text(nonce), now, lease_expires,
                ),
            )
            self._event(
                conn, "task.claimed", task_id=chosen["id"], attempt_id=attempt_id, role=chosen["role"],
                workflow_id=chosen["workflow_id"], ts_ms=now,
                data={"attempt_no": attempt_no, "worker_id": worker_id, "backend": chosen["backend"]},
            )
            return {
                "task": {**chosen, "attempts": attempt_no, "status": "running", "current_attempt_id": attempt_id, "updated_at_ms": now},
                "attempt_id": attempt_id, "attempt_no": attempt_no, "worker_id": worker_id,
                "lease_token": token, "result_nonce": nonce, "claimed_at_ms": now, "lease_expires_at_ms": lease_expires,
            }, None

        return self._write(run)

    def mark_attempt_started(self, attempt_id: str, *, started_at_ms: int | None = None, refill_latency_ms: int | None = None, worker_pid: int | None = None) -> bool:
        started = self.now_ms() if started_at_ms is None else started_at_ms

        def run(conn):
            row = conn.execute("SELECT a.*, t.role, t.workflow_id FROM task_attempts a JOIN tasks t ON t.id=a.task_id WHERE a.id=?", (attempt_id,)).fetchone()
            if row is None or row["status"] != "running":
                return False
            conn.execute(
                "UPDATE task_attempts SET started_at_ms=COALESCE(started_at_ms,?), refill_latency_ms=COALESCE(?,refill_latency_ms), worker_pid=COALESCE(?,worker_pid) WHERE id=?",
                (started, refill_latency_ms, worker_pid, attempt_id),
            )
            self._event(
                conn, "worker.started", task_id=row["task_id"], attempt_id=attempt_id, role=row["role"], workflow_id=row["workflow_id"], ts_ms=started,
                data={"refill_latency_ms": refill_latency_ms if refill_latency_ms is not None else None, "worker_pid": worker_pid},
            )
            return True

        return self._write(run)

    def record_attempt_pid(self, attempt_id: str, pid: int) -> None:
        def run(conn):
            conn.execute("UPDATE task_attempts SET worker_pid=? WHERE id=?", (int(pid), attempt_id))

        self._write(run)

    def heartbeat(self, attempt_id: str, lease_token: str, lease_ms: int, *, now_ms: int | None = None) -> bool:
        now = self.now_ms() if now_ms is None else int(now_ms)
        token_hash = sha256_text(lease_token)
        new_expiry = now + int(lease_ms)

        def run(conn):
            cur = conn.execute(
                """UPDATE task_attempts SET lease_expires_at_ms=?, heartbeat_at_ms=?
                   WHERE id=? AND status='running' AND lease_token_hash=? AND lease_expires_at_ms > ?
                     AND EXISTS (SELECT 1 FROM tasks t WHERE t.id=task_attempts.task_id AND t.status='running' AND t.current_attempt_id=task_attempts.id)""",
                (new_expiry, now, attempt_id, token_hash, now),
            )
            return cur.rowcount == 1

        return self._write(run)

    def _verify_fencing_tx(self, conn: sqlite3.Connection, attempt_id: str, now: int, lease_token: str | None, *, from_recovery: bool = False) -> tuple[dict[str, Any], dict[str, Any]]:
        a_row = conn.execute("SELECT * FROM task_attempts WHERE id=?", (attempt_id,)).fetchone()
        if a_row is None:
            raise LeaseMismatch("ATTEMPT_NOT_FOUND", f"attempt {attempt_id} not found")
        a = dict(a_row)
        t_row = conn.execute("SELECT * FROM tasks WHERE id=?", (a["task_id"],)).fetchone()
        if t_row is None:
            raise StateError("TASK_NOT_FOUND", f"task {a['task_id']} not found")
        t = dict(t_row)
        if t["status"] != "running" or t["current_attempt_id"] != attempt_id:
            if t["status"] == "succeeded" and a["status"] == "succeeded":
                raise StateError("ALREADY_COMMITTED", "attempt already committed successfully")
            raise LeaseMismatch("LEASE_MISMATCH", "task is not currently leased by this attempt")
        if a["status"] != "running":
            raise LeaseMismatch("ATTEMPT_CLOSED", f"attempt status is {a['status']}")
        if from_recovery:
            if a["lease_expires_at_ms"] > now:
                raise LeaseExpired("LEASE_NOT_EXPIRED", "cannot adopt an outbox result before its lease expires")
        else:
            if not lease_token or not secrets.compare_digest(sha256_text(lease_token), a["lease_token_hash"]):
                raise LeaseMismatch("LEASE_TOKEN_MISMATCH", "lease token does not match the current attempt")
            if a["lease_expires_at_ms"] <= now:
                raise LeaseExpired("LEASE_EXPIRED", "lease has expired; worker no longer owns the attempt")
        return a, t

    def _record_usage_tx(
        self, conn: sqlite3.Connection, task: dict[str, Any], attempt: dict[str, Any], usage: Usage | None, now: int,
        *, wall_ms: int | None = None, peak_rss_bytes: int | None = None, cpu_ms: float | None = None,
    ) -> None:
        usage = usage or Usage.unavailable()
        conn.execute(
            """INSERT INTO usage_ledger(task_id,attempt_id,role,recorded_at_ms,source,input_tokens,output_tokens,cache_read_tokens,
               model_calls,agent_starts,cost_usd,pricing_configured,wall_ms,peak_rss_bytes,cpu_ms)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                task["id"], attempt["id"], task["role"], now, usage.source, usage.input_tokens, usage.output_tokens,
                usage.cache_read_tokens, usage.model_calls, usage.agent_starts, usage.cost_usd,
                1 if usage.pricing_configured else 0, wall_ms, peak_rss_bytes, cpu_ms,
            ),
        )
        total = None
        if usage.source != "unavailable" and usage.input_tokens is not None and usage.output_tokens is not None:
            total = usage.input_tokens + usage.output_tokens
        self._event(
            conn, "usage.recorded", task_id=task["id"], attempt_id=attempt["id"], role=task["role"],
            workflow_id=task["workflow_id"], ts_ms=now, data={"source": usage.source, "total_tokens": total},
        )

    def _record_unavailable_usage_tx(self, conn: sqlite3.Connection, task: dict[str, Any], attempt: dict[str, Any], now: int, *, wall_ms: int | None = None) -> None:
        if conn.execute("SELECT 1 FROM usage_ledger WHERE attempt_id=?", (attempt["id"],)).fetchone():
            return
        self._record_usage_tx(conn, task, attempt, Usage.unavailable(), now, wall_ms=wall_ms)

    def fail_attempt(
        self, attempt_id: str, lease_token: str | None, *, error_code: str, error_message: str, error_class: str = "permanent",
        retryable: bool, retry_backoff_ms: int = 0, usage: Usage | None = None, wall_ms: int | None = None,
        peak_rss_bytes: int | None = None, cpu_ms: float | None = None, diagnostics: dict[str, Any] | None = None,
        worker_finished_at_ms: int | None = None, now_ms: int | None = None, terminal_status: str = "failed", from_recovery: bool = False,
    ) -> dict[str, Any]:
        now = self.now_ms() if now_ms is None else int(now_ms)

        def run(conn):
            a, t = self._verify_fencing_tx(conn, attempt_id, now, lease_token, from_recovery=from_recovery)
            retry = bool(retryable) and int(t["attempts"]) < int(t["max_attempts"])
            a_status = "timed_out" if error_class == "timeout" else "failed"
            conn.execute(
                """UPDATE task_attempts SET status=?, error_code=?, error_class=?, error_message=?, finished_executing_at_ms=COALESCE(?,finished_executing_at_ms),
                   committed_at_ms=?, diagnostics_json=? WHERE id=?""",
                (a_status, error_code, error_class, (error_message or "")[:2000], worker_finished_at_ms, now, canonical_json(diagnostics or {}), attempt_id),
            )
            if retry:
                not_before = now + max(0, int(retry_backoff_ms))
                conn.execute(
                    """UPDATE tasks SET status='pending', current_attempt_id=NULL, error_code=?, error_class=?, error_message=?,
                       not_before_ms=?, updated_at_ms=? WHERE id=?""",
                    (error_code, error_class, (error_message or "")[:2000], not_before, now, t["id"]),
                )
                event_kind = "task.retry_scheduled"
                status = "pending"
            else:
                status = terminal_status if terminal_status in ("failed", "quarantined", "cancelled") else "failed"
                conn.execute(
                    """UPDATE tasks SET status=?, current_attempt_id=NULL, error_code=?, error_class=?, error_message=?,
                       completed_at_ms=?, updated_at_ms=? WHERE id=?""",
                    (status, error_code, error_class, (error_message or "")[:2000], now, now, t["id"]),
                )
                event_kind = f"task.{status}"
            self._record_usage_tx(conn, t, a, usage, now, wall_ms=wall_ms, peak_rss_bytes=peak_rss_bytes, cpu_ms=cpu_ms)
            self._event(
                conn, "attempt.failed", task_id=t["id"], attempt_id=attempt_id, role=t["role"], workflow_id=t["workflow_id"], ts_ms=now,
                data={"attempt_no": int(t["attempts"]), "error_code": error_code, "error_class": error_class, "retryable": bool(retry), "error_message": (error_message or "")[:500]},
            )
            self._event(
                conn, event_kind, task_id=t["id"], attempt_id=attempt_id, role=t["role"], workflow_id=t["workflow_id"], ts_ms=now,
                data={"error_code": error_code, "error_class": error_class, "attempts": int(t["attempts"]), "not_before_ms": now + max(0, int(retry_backoff_ms)) if retry else None},
            )
            return {"task_id": t["id"], "attempt_id": attempt_id, "task_status": status, "retry_scheduled": retry}

        return self._write(run)

    def complete_attempt(
        self, attempt_id: str, lease_token: str | None, *, result: dict[str, Any], artifacts: list[dict[str, Any]],
        reviews: list[dict[str, Any]], usage: Usage | None, blob_sizes: dict[str, int] | None = None, wall_ms: int | None = None,
        peak_rss_bytes: int | None = None, cpu_ms: float | None = None, diagnostics: dict[str, Any] | None = None,
        worker_finished_at_ms: int | None = None, now_ms: int | None = None, from_recovery: bool = False,
    ) -> dict[str, Any]:
        """Fenced transactional ingestion of a staged result, artifacts and reviews."""
        now = self.now_ms() if now_ms is None else int(now_ms)
        blob_sizes = blob_sizes or {}
        result = result if isinstance(result, dict) else {"value": result}
        result_json = canonical_json(result)
        result_hash = sha256_text(result_json)

        def run(conn):
            a_row = conn.execute("SELECT * FROM task_attempts WHERE id=?", (attempt_id,)).fetchone()
            t_row = conn.execute("SELECT * FROM tasks WHERE id=?", (a_row["task_id"],)).fetchone() if a_row else None
            if a_row and t_row and a_row["status"] == "succeeded" and t_row["status"] == "succeeded" and t_row["current_attempt_id"] == attempt_id:
                return {"task_id": t_row["id"], "attempt_id": attempt_id, "idempotent": True}
            a, t = self._verify_fencing_tx(conn, attempt_id, now, lease_token, from_recovery=from_recovery)
            input_rows = conn.execute("SELECT artifact_version_id, digest FROM task_artifact_inputs WHERE task_id=?", (t["id"],)).fetchall()
            input_digests = {str(r["artifact_version_id"]): str(r["digest"]) for r in input_rows}
            planned_versions: list[dict[str, Any]] = []
            seen_logical: set[str] = set()
            for art in artifacts:
                logical_key = art["logical_key"]
                if logical_key in seen_logical:
                    raise ValidationError("DUPLICATE_ARTIFACT_KEY", f"attempt declared logical key {logical_key!r} more than once")
                seen_logical.add(logical_key)
                digest = art["digest"]
                blob = conn.execute("SELECT * FROM artifact_blobs WHERE digest=?", (digest,)).fetchone()
                if blob is None:
                    size = int(blob_sizes.get(digest, art.get("size_bytes", -1)))
                    if size < 0:
                        raise ValidationError("BLOB_MISSING", f"blob {digest} is not in CAS registry")
                    conn.execute("INSERT INTO artifact_blobs(digest,size_bytes,created_at_ms) VALUES(?,?,?)", (digest, size, now))
                elif digest in blob_sizes and int(blob["size_bytes"]) != int(blob_sizes[digest]):
                    raise StateError("BLOB_SIZE_MISMATCH", f"existing blob {digest} has different size")
                head = conn.execute("SELECT * FROM artifact_heads WHERE logical_key=?", (logical_key,)).fetchone()
                base = art.get("base_version_id")
                if head is None:
                    if base is not None:
                        raise ArtifactConflict("ARTIFACT_BASE_CONFLICT", f"base version {base} supplied for new logical key {logical_key}")
                    version = 1
                else:
                    if base is None:
                        raise ArtifactConflict("ARTIFACT_BASE_CONFLICT", f"logical key {logical_key} already exists at {head['artifact_version_id']}; expected base_version_id is required")
                    if str(head["artifact_version_id"]) != str(base):
                        raise ArtifactConflict("ARTIFACT_BASE_CONFLICT", f"stale base version for {logical_key}: head is {head['artifact_version_id']}, got {base}")
                    base_row = conn.execute("SELECT * FROM artifact_versions WHERE id=?", (base,)).fetchone()
                    if base_row is None or base_row["logical_key"] != logical_key:
                        raise ArtifactConflict("ARTIFACT_BASE_CONFLICT", f"base version {base} does not belong to {logical_key}")
                    version = int(base_row["version"]) + 1
                planned_versions.append({**art, "version": version})

            for rev in reviews:
                target = rev.get("artifact_version_id")
                digest = rev.get("artifact_digest")
                if target not in input_digests:
                    raise ValidationError("REVIEW_TARGET_NOT_INPUT", f"review gate {rev.get('gate')} targets {target}, which is not an input artifact of this task; self-review is forbidden")
                if input_digests[target] != digest:
                    raise ValidationError("REVIEW_DIGEST_MISMATCH", f"review digest does not match immutable version {target}")
                if rev.get("verdict") not in ("pass", "revise", "fail"):
                    raise ValidationError("INVALID_REVIEW_VERDICT", f"invalid review verdict {rev.get('verdict')!r}")

            created_versions: list[dict[str, Any]] = []
            for art in planned_versions:
                vid = _new_id("v")
                conn.execute(
                    """INSERT INTO artifact_versions(id,logical_key,version,digest,kind,schema_version,media_type,task_id,attempt_id,producer_role,created_at_ms,metadata_json)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        vid, art["logical_key"], art["version"], art["digest"], art["kind"], art["schema_version"], art["media_type"],
                        t["id"], attempt_id, t["role"], now, canonical_json(art.get("metadata") or {}),
                    ),
                )
                conn.execute(
                    "INSERT INTO artifact_heads(logical_key,artifact_version_id,updated_at_ms) VALUES(?,?,?) ON CONFLICT(logical_key) DO UPDATE SET artifact_version_id=excluded.artifact_version_id, updated_at_ms=excluded.updated_at_ms",
                    (art["logical_key"], vid, now),
                )
                created_versions.append({
                    "id": vid, "logical_key": art["logical_key"], "version": art["version"], "digest": art["digest"],
                    "kind": art["kind"], "schema_version": art["schema_version"], "media_type": art["media_type"],
                    "metadata": art.get("metadata") or {}, "producer_role": t["role"],
                })
                self._event(
                    conn, "artifact.version_created", task_id=t["id"], attempt_id=attempt_id, role=t["role"],
                    workflow_id=t["workflow_id"], ts_ms=now,
                    data={"artifact_version_id": vid, "logical_key": art["logical_key"], "version": art["version"], "digest": art["digest"], "kind": art["kind"]},
                )

            created_reviews: list[dict[str, Any]] = []
            for rev in reviews:
                rid = _new_id("r")
                conn.execute(
                    """INSERT INTO reviews(id,artifact_version_id,artifact_digest,gate,criteria_version,verdict,findings_json,reviewer_task_id,reviewer_attempt_id,reviewer_role,created_at_ms)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        rid, rev["artifact_version_id"], rev["artifact_digest"], rev["gate"], rev["criteria_version"], rev["verdict"],
                        canonical_json(rev.get("findings") or []), t["id"], attempt_id, t["role"], now,
                    ),
                )
                created_reviews.append({"id": rid, **rev, "reviewer_role": t["role"]})
                self._event(
                    conn, "review.recorded", task_id=t["id"], attempt_id=attempt_id, role=t["role"], workflow_id=t["workflow_id"], ts_ms=now,
                    data={"review_id": rid, "gate": rev["gate"], "verdict": rev["verdict"], "criteria_version": rev["criteria_version"], "artifact_version_id": rev["artifact_version_id"], "artifact_digest": rev["artifact_digest"]},
                )

            conn.execute(
                """UPDATE task_attempts SET status='succeeded', finished_executing_at_ms=COALESCE(?,finished_executing_at_ms),
                   committed_at_ms=?, diagnostics_json=?, error_code=NULL, error_class=NULL, error_message=NULL WHERE id=?""",
                (worker_finished_at_ms, now, canonical_json(diagnostics or {}), attempt_id),
            )
            conn.execute(
                """UPDATE tasks SET status='succeeded', result_json=?, result_hash=?, current_attempt_id=?, completed_at_ms=?, updated_at_ms=?,
                   error_code=NULL, error_class=NULL, error_message=NULL WHERE id=?""",
                (result_json, result_hash, attempt_id, now, now, t["id"]),
            )
            self._record_usage_tx(conn, t, a, usage, now, wall_ms=wall_ms, peak_rss_bytes=peak_rss_bytes, cpu_ms=cpu_ms)
            self._event(
                conn, "task.succeeded", task_id=t["id"], attempt_id=attempt_id, role=t["role"], workflow_id=t["workflow_id"], ts_ms=now,
                data={
                    "attempts": int(t["attempts"]), "result_hash": result_hash, "artifacts": [v["id"] for v in created_versions],
                    "reviews": [r["id"] for r in created_reviews],
                    "ingest_latency_ms": (now - int(worker_finished_at_ms)) if worker_finished_at_ms else None,
                },
            )
            return {
                "task_id": t["id"], "attempt_id": attempt_id, "idempotent": False, "artifacts": created_versions,
                "reviews": created_reviews, "result_hash": result_hash, "ingested_at_ms": now,
            }

        return self._write(run)

    # ------------------------------------------------------------------ artifact metadata queries
    def get_artifact_version(self, version_id: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute(
                "SELECT v.*, b.size_bytes FROM artifact_versions v JOIN artifact_blobs b ON b.digest=v.digest WHERE v.id=?",
                (version_id,),
            ).fetchone()
            if row is None:
                return None
            d = dict(row)
            d["metadata"] = json.loads(d.pop("metadata_json") or "{}")
            return d

        return self._read(run)

    def get_head(self, logical_key: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute(
                """SELECT h.logical_key AS head_logical_key, h.updated_at_ms AS head_updated_at_ms, h.artifact_version_id, v.*, b.size_bytes
                   FROM artifact_heads h JOIN artifact_versions v ON v.id=h.artifact_version_id JOIN artifact_blobs b ON b.digest=v.digest
                   WHERE h.logical_key=?""",
                (logical_key,),
            ).fetchone()
            if row is None:
                return None
            d = dict(row)
            d["metadata"] = json.loads(d.pop("metadata_json") or "{}")
            return d

        return self._read(run)

    def list_versions(self, logical_key: str) -> list[dict[str, Any]]:
        def run(conn):
            rows = conn.execute(
                "SELECT v.*, b.size_bytes FROM artifact_versions v JOIN artifact_blobs b ON b.digest=v.digest WHERE v.logical_key=? ORDER BY v.version ASC",
                (logical_key,),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["metadata"] = json.loads(d.pop("metadata_json") or "{}")
                out.append(d)
            return out

        return self._read(run)

    def list_heads(self) -> list[dict[str, Any]]:
        def run(conn):
            rows = conn.execute(
                """SELECT h.logical_key, h.updated_at_ms, v.id AS artifact_version_id, v.version, v.digest, v.kind, v.schema_version, v.producer_role
                   FROM artifact_heads h JOIN artifact_versions v ON v.id=h.artifact_version_id ORDER BY h.logical_key"""
            ).fetchall()
            return [dict(r) for r in rows]

        return self._read(run)

    def latest_review(self, artifact_version_id: str, gate: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT * FROM reviews WHERE artifact_version_id=? AND gate=? ORDER BY seq DESC LIMIT 1", (artifact_version_id, gate)).fetchone()
            if row is None:
                return None
            d = dict(row)
            d["findings"] = json.loads(d.pop("findings_json") or "[]")
            return d

        return self._read(run)

    def list_reviews(self, artifact_version_id: str, gate: str | None = None) -> list[dict[str, Any]]:
        def run(conn):
            if gate:
                rows = conn.execute("SELECT * FROM reviews WHERE artifact_version_id=? AND gate=? ORDER BY seq ASC", (artifact_version_id, gate)).fetchall()
            else:
                rows = conn.execute("SELECT * FROM reviews WHERE artifact_version_id=? ORDER BY seq ASC", (artifact_version_id,)).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["findings"] = json.loads(d.pop("findings_json") or "[]")
                out.append(d)
            return out

        return self._read(run)

    def get_submission_by_key(self, submission_key: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT * FROM submissions WHERE submission_key=?", (submission_key,)).fetchone()
            return _row_dict(row)

        return self._read(run)

    def get_submission_for_version(self, version_id: str) -> dict[str, Any] | None:
        def run(conn):
            row = conn.execute("SELECT * FROM submissions WHERE artifact_version_id=?", (version_id,)).fetchone()
            return _row_dict(row)

        return self._read(run)

    def list_submissions(self) -> list[dict[str, Any]]:
        def run(conn):
            return [dict(r) for r in conn.execute("SELECT * FROM submissions ORDER BY submitted_at_ms ASC, logical_key ASC").fetchall()]

        return self._read(run)

    def try_submit(self, *, submission_key: str, logical_key: str, artifact_version_id: str, policy: QualityPolicy, now_ms: int | None = None) -> dict[str, Any]:
        """Validate exact-version quality gates and submit idempotently."""
        if not submission_key or not logical_key:
            raise ValidationError("INVALID_SUBMISSION", "submission_key and logical_key are required")
        now = self.now_ms() if now_ms is None else int(now_ms)

        def run(conn):
            existing = conn.execute("SELECT * FROM submissions WHERE submission_key=?", (submission_key,)).fetchone()
            if existing is not None:
                if existing["artifact_version_id"] != artifact_version_id or existing["logical_key"] != logical_key:
                    raise IdempotencyConflict("SUBMISSION_KEY_CONFLICT", "submission_key already used for a different version")
                return {**dict(existing), "idempotent": True}
            version = conn.execute("SELECT * FROM artifact_versions WHERE id=?", (artifact_version_id,)).fetchone()
            if version is None:
                raise NotFoundError("ARTIFACT_NOT_FOUND", f"artifact version {artifact_version_id} not found")
            if version["logical_key"] != logical_key:
                raise ValidationError("ARTIFACT_KEY_MISMATCH", f"version {artifact_version_id} belongs to {version['logical_key']}, not {logical_key}")
            head = conn.execute("SELECT * FROM artifact_heads WHERE logical_key=?", (logical_key,)).fetchone()
            if head is None or head["artifact_version_id"] != artifact_version_id:
                raise ArtifactConflict("ARTIFACT_NOT_CURRENT", f"version {artifact_version_id} is not the current head for {logical_key}")
            existing_version = conn.execute("SELECT * FROM submissions WHERE artifact_version_id=?", (artifact_version_id,)).fetchone()
            if existing_version is not None:
                return {**dict(existing_version), "idempotent": True}
            reasons = quality.check_policy_conn(conn, version, policy)
            if reasons:
                raise ValidationError("QUALITY_GATE_FAILED", "; ".join(reasons))
            sid = _new_id("s")
            conn.execute(
                "INSERT INTO submissions(id,submission_key,logical_key,artifact_version_id,artifact_digest,policy_name,policy_version,submitted_at_ms) VALUES(?,?,?,?,?,?,?,?)",
                (sid, submission_key, logical_key, artifact_version_id, version["digest"], policy.name, policy.version, now),
            )
            self._event(
                conn, "artifact.submitted", ts_ms=now,
                data={"submission_id": sid, "submission_key": submission_key, "logical_key": logical_key, "artifact_version_id": artifact_version_id, "artifact_digest": version["digest"], "policy_name": policy.name, "policy_version": policy.version},
            )
            row = conn.execute("SELECT * FROM submissions WHERE id=?", (sid,)).fetchone()
            return {**dict(row), "idempotent": False}

        return self._write(run)

    # ------------------------------------------------------------------ usage / metrics queries
    def list_usage(self) -> list[dict[str, Any]]:
        def run(conn):
            return [dict(r) for r in conn.execute("SELECT * FROM usage_ledger ORDER BY id ASC").fetchall()]

        return self._read(run)

    def record_metrics_sample(self, sample: dict[str, Any], ts_ms: int | None = None) -> None:
        ts = self.now_ms() if ts_ms is None else int(ts_ms)

        def run(conn):
            conn.execute(
                """INSERT INTO metrics_samples(ts_ms,configured_max_running,db_running,active_workers,awaiting_ingest,inflight_model_calls,ready_pending,role_running_json,process_rss_bytes)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (
                    ts, int(sample.get("configured_max_running", 0)), int(sample.get("db_running", 0)), int(sample.get("active_workers", 0)),
                    int(sample.get("awaiting_ingest", 0)), int(sample.get("inflight_model_calls", 0)), int(sample.get("ready_pending", 0)),
                    canonical_json(sample.get("role_running") or {}), sample.get("process_rss_bytes"),
                ),
            )

        self._write(run)

    def list_metrics_samples(self, limit: int = 5000) -> list[dict[str, Any]]:
        def run(conn):
            rows = conn.execute("SELECT * FROM metrics_samples ORDER BY id ASC LIMIT ?", (int(limit),)).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["role_running"] = json.loads(d.pop("role_running_json") or "{}")
                out.append(d)
            return out

        return self._read(run)

    def task_graph(self) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
        def run(conn):
            tasks = [dict(r) for r in conn.execute("SELECT * FROM tasks ORDER BY created_at_ms ASC, id ASC").fetchall()]
            deps = [dict(r) for r in conn.execute("SELECT task_id, depends_on FROM task_deps").fetchall()]
            return tasks, deps

        return self._read(run)

    def export_state_summary(self) -> dict[str, Any]:
        def run(conn):
            return {
                "tasks_by_status": {str(r["status"]): int(r["n"]) for r in conn.execute("SELECT status, COUNT(*) AS n FROM tasks GROUP BY status").fetchall()},
                "attempts_by_status": {str(r["status"]): int(r["n"]) for r in conn.execute("SELECT status, COUNT(*) AS n FROM task_attempts GROUP BY status").fetchall()},
                "artifact_versions": int(conn.execute("SELECT COUNT(*) AS n FROM artifact_versions").fetchone()["n"]),
                "reviews": int(conn.execute("SELECT COUNT(*) AS n FROM reviews").fetchone()["n"]),
                "submissions": int(conn.execute("SELECT COUNT(*) AS n FROM submissions").fetchone()["n"]),
                "usage_rows": int(conn.execute("SELECT COUNT(*) AS n FROM usage_ledger").fetchone()["n"]),
                "events": int(conn.execute("SELECT COUNT(*) AS n FROM events").fetchone()["n"]),
            }

        return self._read(run)

    def integrity_check(self) -> dict[str, Any]:
        def run(conn):
            integrity = [str(r[0]) for r in conn.execute("PRAGMA integrity_check").fetchall()]
            fk = [dict(r) for r in conn.execute("PRAGMA foreign_key_check").fetchall()]
            return {"integrity_check": integrity, "foreign_key_violations": fk}

        return self._read(run)
