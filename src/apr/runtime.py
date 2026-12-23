"""Single-host deterministic runtime loop: plan, lease, execute, ingest, refill."""
from __future__ import annotations

import os
import queue
import secrets
import shutil
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .artifacts import ArtifactStore
from .backends import build_backends
from .backends.base import Backend, ExecutionRequest, RunControl
from .backends.manifest import failure_result, load_manifest_file
from .config import ResolvedConfig, load_application
from .context import ValidationContext, run_plan_cycle
from .errors import (
    AprError,
    ArtifactConflict,
    ExecutionCancelled,
    IntegrityError,
    LeaseError,
    LeaseExpired,
    LeaseMismatch,
    NotFoundError,
    StateError,
    StorageUnavailableError,
    ValidationError,
    WorkerFailure,
)
from .model import ERROR_CLASSES, RawExecutionResult, Usage, ValidationOutcome
from .proc import free_disk_mb, sample_process_tree
from .store import Store
from .util import backoff_delay_ms, canonical_json


@dataclass
class ActiveAttempt:
    attempt_id: str
    task: dict[str, Any]
    claim: dict[str, Any]
    request: ExecutionRequest
    workspace: Path
    backend: Backend
    control: RunControl
    started_monotonic: float
    worker_thread: threading.Thread | None = None
    monitor_thread: threading.Thread | None = None
    state: str = "starting"
    raw_result: RawExecutionResult | None = None
    result_ready_at_monotonic: float | None = None
    finished_at_ms: int | None = None
    peak_rss_bytes: int | None = None
    cpu_ms: float | None = None
    closed_event: threading.Event = field(default_factory=threading.Event)
    state_lock: threading.Lock = field(default_factory=threading.Lock)


class Runtime:
    def __init__(
        self,
        cfg: ResolvedConfig,
        *,
        app=None,
        backends: dict[str, Backend] | None = None,
        host_id: str | None = None,
        test_hooks: dict[str, Any] | None = None,
    ):
        self.cfg = cfg
        self.runtime_dir = cfg.runtime_dir
        for d in (self.runtime_dir, cfg.state_dir, cfg.log_dir, cfg.work_dir, cfg.artifacts_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.store = Store(
            cfg.db_path,
            busy_timeout_ms=min(200, max(20, cfg.runtime.db_busy_retry_ms // 5)),
            busy_retry_ms=cfg.runtime.db_busy_retry_ms,
        )
        self.artifacts = ArtifactStore(cfg.runtime_dir, max_artifact_bytes=cfg.quality.max_artifact_bytes, clock=self.store.clock)
        self.app = app if app is not None else load_application(cfg)
        self.backends: dict[str, Backend] = backends if backends is not None else build_backends(cfg)
        if cfg.default_backend not in self.backends:
            raise ValidationError("UNKNOWN_BACKEND", f"default_backend {cfg.default_backend!r} is not built")
        self.workflow_id = str(getattr(self.app, "workflow_id", None) or getattr(self.app, "name", None) or "main")
        self.app_config_version = str(getattr(self.app, "config_version", "1"))
        self.host_id = host_id or f"host-{os.getpid()}-{secrets.token_hex(3)}"
        self.worker_id = f"{self.host_id}:{os.getpid()}"
        self.test_hooks = dict(test_hooks or {})

        self.store.set_meta("application", str(getattr(self.app, "name", cfg.application)))
        self.store.set_meta("config_hash", cfg.config_hash)
        self.store.set_meta("config_snapshot", canonical_json(cfg.public_snapshot()))
        self.store.set_meta("app_config_version", self.app_config_version)
        self.store.set_meta("backend_capabilities", canonical_json({n: b.capabilities().to_dict() for n, b in self.backends.items()}))
        for key, policy in cfg.budgets.items():
            self.store.set_budget(key, policy)

        self.active: dict[str, ActiveAttempt] = {}
        self._active_lock = threading.Lock()
        self._result_queue: queue.Queue[str] = queue.Queue()
        self._wake = threading.Event()
        self._deferred_results: list[str] = []
        self._retry_after_monotonic = 0.0
        self._drain_reason: str | None = None
        self._drain_since: float | None = None
        self._external_drain_reason: str | None = None
        self._drain_cancel_sent = False
        self._last_blocked: str | None = None
        self._slot_released_ms: int | None = None
        self._plan_dirty = True
        self._last_plan_monotonic = 0.0
        self._last_sample_monotonic = 0.0
        self._last_plan_result: dict[str, Any] | None = None
        self._inflight_model_calls = 0
        self._model_lock = threading.Lock()
        self._peak_lock = threading.Lock()
        self._peaks: dict[str, int] = {"active_workers": 0, "awaiting_ingest": 0, "inflight_model_calls": 0}
        self._recovered_from_outbox = 0
        self._claimed_count = 0
        self._completed_count = 0
        self._failed_attempt_count = 0
        self._last_active_count_for_sample = -1
        self._stop_reason: str | None = None
        self._sampler_stop = threading.Event()
        self._sampler_thread: threading.Thread | None = None

    # ------------------------------------------------------------------ public controls
    def request_drain(self, reason: str = "operator") -> None:
        if self._external_drain_reason is None:
            self._external_drain_reason = reason

    def recover_from_outbox_once(self) -> dict[str, Any]:
        """Recover expired leases and adopt verifiable outbox results if present."""
        before = self._recovered_from_outbox
        self._recover_expired_outbox()
        return {"recovered": self._recovered_from_outbox - before}

    def _model_delta(self, delta: int) -> None:
        with self._model_lock:
            self._inflight_model_calls = max(0, self._inflight_model_calls + int(delta))
            inflight = self._inflight_model_calls
        with self._peak_lock:
            self._peaks["inflight_model_calls"] = max(self._peaks["inflight_model_calls"], inflight)

    def _note_peaks(self) -> None:
        with self._active_lock:
            items = list(self.active.values())
        active = 0
        awaiting = 0
        for a in items:
            with a.state_lock:
                state = a.state
            if state in ("starting", "running"):
                active += 1
            elif state in ("result_ready", "awaiting_ingest"):
                awaiting += 1
        with self._model_lock:
            inflight = self._inflight_model_calls
        with self._peak_lock:
            self._peaks["active_workers"] = max(self._peaks["active_workers"], active)
            self._peaks["awaiting_ingest"] = max(self._peaks["awaiting_ingest"], awaiting)
            self._peaks["inflight_model_calls"] = max(self._peaks["inflight_model_calls"], inflight)

    def _best_effort_event(self, kind: str, **kwargs: Any) -> None:
        try:
            self.store.emit_event(kind, **kwargs)
        except Exception:
            pass

    def _safe_record_pid(self, attempt_id: str, pid: int) -> None:
        try:
            self.store.record_attempt_pid(attempt_id, pid)
        except Exception:
            pass

    # ------------------------------------------------------------------ run loop
    def run(
        self,
        *,
        max_seconds: float | None = None,
        exit_when_idle: bool | None = None,
        idle_grace_ms: int | None = None,
        drain_grace_seconds: float | None = None,
        drain_file: str | Path | None = None,
        label: str | None = None,
    ) -> dict[str, Any]:
        exit_when_idle = self.cfg.runtime.exit_when_idle if exit_when_idle is None else bool(exit_when_idle)
        idle_grace_s = (self.cfg.runtime.idle_grace_ms if idle_grace_ms is None else int(idle_grace_ms)) / 1000.0
        drain_grace_s = (self.cfg.supervisor.drain_grace_seconds if drain_grace_seconds is None else float(drain_grace_seconds))
        drain_path = Path(drain_file).resolve() if drain_file else None
        started_wall = self.store.now_ms()
        started_mono = time.monotonic()
        idle_since: float | None = None
        total_loops = 0
        self._stop_reason = None
        self.store.emit_event("runtime.epoch_started", role=None, data={"host_id": self.host_id, "worker_id": self.worker_id, "pid": os.getpid(), "label": label, "config_hash": self.cfg.config_hash})
        self._sampler_stop.clear()
        self._sampler_thread = threading.Thread(target=self._sampler_loop, name="apr-metrics-sampler", daemon=True)
        self._sampler_thread.start()
        try:
            self._recover_expired_outbox()
            while True:
                loop_now = time.monotonic()
                total_loops += 1
                # 1) signals and default drain triggers
                self._check_drain(max_seconds, started_mono, drain_path, now_mono=loop_now)
                # 2) deterministic planning (before claims) when state is dirty
                if self._drain_reason is None and (self._plan_dirty or loop_now - self._last_plan_monotonic >= 0.25):
                    try:
                        plan_res = run_plan_cycle(
                            self.store,
                            self.app,
                            workflow_id=self.workflow_id,
                            config_version=self.app_config_version,
                            default_backend=self.cfg.default_backend,
                            allowed_backends=set(self.backends),
                            app_config=self.cfg.application_config,
                            role_wip_limits=self.cfg.scheduler.role_wip_limits,
                            max_pending=self.cfg.scheduler.max_pending,
                        )
                    except StorageUnavailableError:
                        self._plan_dirty = True
                        plan_res = None
                    except Exception as exc:
                        self._best_effort_event("planner.failed", data={"error": f"{type(exc).__name__}: {exc}"[:1000]})
                        raise
                    if plan_res is not None:
                        self._last_plan_result = plan_res
                        self._last_plan_monotonic = time.monotonic()
                        if plan_res["plan"]["created"] or plan_res["submitted"]:
                            self._plan_dirty = True
                        else:
                            self._plan_dirty = False
                # 3) ingest completed workers before refilling slots
                self._pump_results()
                self._retry_deferred_results(loop_now)
                # 4) recover expired leases / adopt outbox (single-controller owner)
                self._recover_expired_outbox()
                # 5) rolling refill
                self._check_drain(max_seconds, started_mono, drain_path, now_mono=time.monotonic())
                if self._drain_reason is None and self.store.is_paused() is None:
                    self._launch_ready()
                # 6) telemetry sample
                self._maybe_sample(force=False)
                # 7) drain / idle decisions
                active_count = len(self.active)
                if self._drain_reason is not None:
                    if self._drain_since is None:
                        self._drain_since = time.monotonic()
                    if active_count == 0:
                        self._stop_reason = self._drain_reason
                        break
                    elapsed_drain = time.monotonic() - self._drain_since
                    if elapsed_drain >= drain_grace_s and not self._drain_cancel_sent:
                        self._drain_cancel_sent = True
                        for a in list(self.active.values()):
                            a.control.request_stop("drain_timeout")
                        self._best_effort_event("runtime.force_drain", data={"reason": self._drain_reason, "active": active_count})
                    if elapsed_drain >= drain_grace_s + max(0.2, self.cfg.runtime.cancel_grace_ms / 1000.0 + 0.2):
                        self._stop_reason = self._drain_reason + ":forced"
                        break
                else:
                    if active_count == 0 and exit_when_idle:
                        idle_ok = self._last_blocked in ("queue:empty", "dependency:failed")
                        if idle_ok and self.store.is_paused() is None:
                            if idle_since is None:
                                idle_since = time.monotonic()
                            elif time.monotonic() - idle_since >= idle_grace_s:
                                self._stop_reason = "idle"
                                break
                        else:
                            idle_since = None
                    else:
                        idle_since = None
                # 8) wait for a worker event or poll interval
                if active_count > 0 or self._deferred_results:
                    timeout = self.cfg.scheduler.poll_interval_ms / 1000.0
                    if self._deferred_results:
                        timeout = min(timeout, max(0.01, self._retry_after_monotonic - time.monotonic()))
                    self._wake.wait(timeout=max(0.005, timeout))
                    self._wake.clear()
                else:
                    # Idle planner wake-up: poll for newly available tasks / external state
                    self._wake.wait(timeout=min(0.2, max(0.01, self.cfg.scheduler.poll_interval_ms / 1000.0)))
                    self._wake.clear()
        finally:
            self._sampler_stop.set()
            if self._sampler_thread is not None and self._sampler_thread is not threading.current_thread():
                self._sampler_thread.join(timeout=2.0)
            self._maybe_sample(force=True)
            active_left = len(self.active)
            ended_wall = self.store.now_ms()
            try:
                prior = self.store.get_control("observation_peaks") or {}
                merged = {k: max(int(prior.get(k, 0) or 0), int(self._peaks[k])) for k in ("active_workers", "awaiting_ingest", "inflight_model_calls")}
                merged["updated_at_ms"] = ended_wall
                self.store.set_control("observation_peaks", merged)
            except Exception:
                pass
            summary = {
                "host_id": self.host_id,
                "worker_id": self.worker_id,
                "label": label,
                "reason": self._stop_reason or self._drain_reason or "stopped",
                "started_at_ms": started_wall,
                "ended_at_ms": ended_wall,
                "wall_ms": ended_wall - started_wall,
                "loops": total_loops,
                "tasks_claimed": self._claimed_count,
                "tasks_succeeded": self._completed_count,
                "attempts_failed": self._failed_attempt_count,
                "recovered_from_outbox": self._recovered_from_outbox,
                "remaining_active": active_left,
                "last_blocked_reason": self._last_blocked,
                "config_hash": self.cfg.config_hash,
                "workflow_id": self.workflow_id,
                "observed_peaks": dict(self._peaks),
            }
            try:
                self.store.emit_event("runtime.epoch_finished", data=summary)
            except Exception:
                pass
            self._shutdown_threads(force=active_left > 0)
        return summary

    def _shutdown_threads(self, *, force: bool) -> None:
        for a in list(self.active.values()):
            if force and not a.control.cancel_event.is_set():
                a.control.request_stop("runtime_exit")
            try:
                a.control.kill_now()
            except Exception:
                pass
            a.closed_event.set()
            for t in (a.monitor_thread, a.worker_thread):
                if t is not None and t.is_alive() and t is not threading.current_thread():
                    t.join(timeout=0.3)

    def _check_drain(self, max_seconds: float | None, started_mono: float, drain_path: Path | None, *, now_mono: float) -> None:
        if self._drain_reason is not None:
            return
        reason: str | None = None
        if self._external_drain_reason:
            reason = self._external_drain_reason
        elif drain_path is not None and drain_path.exists():
            try:
                import json

                data = json.loads(drain_path.read_text(encoding="utf-8"))
                if isinstance(data, dict) and data.get("drain") is True:
                    reason = str(data.get("reason") or "supervisor_drain")
            except Exception:
                reason = reason or None
        if reason is None:
            try:
                paused = self.store.is_paused()
            except StorageUnavailableError:
                paused = None
            if paused is not None:
                reason = "paused"
        if reason is None and max_seconds is not None and now_mono - started_mono >= float(max_seconds):
            reason = "epoch_limit"
        if reason is not None:
            self._drain_reason = reason
            self._drain_since = time.monotonic()
            self._best_effort_event("runtime.drain_started", data={"reason": reason, "active": len(self.active)})

    # ------------------------------------------------------------------ launching
    def _launch_ready(self) -> None:
        try:
            if free_disk_mb(self.runtime_dir) < self.cfg.runtime.min_free_disk_mb:
                self._last_blocked = "resource:disk_free"
                self._slot_released_ms = None
                return
        except OSError:
            pass
        while len(self.active) < self.cfg.scheduler.max_running:
            try:
                claim, blocked = self.store.claim_next(
                    self.worker_id,
                    max_running=self.cfg.scheduler.max_running,
                    role_limits=self.cfg.scheduler.role_limits,
                    upstream_guards=self.cfg.scheduler.upstream_guards,
                    aging_per_second=self.cfg.scheduler.aging_per_second,
                    aging_cap=self.cfg.scheduler.aging_cap,
                    lease_ms=self.cfg.scheduler.lease_ms,
                )
            except StorageUnavailableError:
                return
            if claim is None:
                self._last_blocked = blocked or "no_eligible_task"
                if blocked in ("queue:empty", "dependency:failed", "paused"):
                    self._slot_released_ms = None
                break
            if self._drain_reason is not None:
                # A race with a newly arrived drain signal: release the just-claimed attempt.
                self._fail_claim_direct(claim, "DRAIN_REQUESTED", "lease claimed during drain", "resource", True, 0)
                break
            refill_ms = None
            if self._slot_released_ms is not None:
                refill_ms = max(0, self.store.now_ms() - self._slot_released_ms)
                self._slot_released_ms = None
            self._launch_claim(claim, refill_ms)
        self._maybe_sample(force=False)

    def _launch_claim(self, claim: dict[str, Any], refill_ms: int | None) -> None:
        task = claim["task"]
        attempt_id = claim["attempt_id"]
        backend = self.backends.get(task["backend"])
        if backend is None:
            self._fail_claim_direct(claim, "UNKNOWN_BACKEND", f"task backend {task['backend']!r} is not configured", "permanent", False, 0)
            return
        try:
            ws = self.artifacts.create_workspace(attempt_id)
            inputs = self.store.task_input_artifacts(task["id"])
            materialized = self.artifacts.materialize_inputs(ws, inputs)
        except Exception as exc:
            self._fail_claim_direct(claim, "WORKSPACE_PREP_FAILED", f"{type(exc).__name__}: {exc}", "resource", True, 0)
            return
        control = RunControl(
            grace_seconds=max(0.05, self.cfg.runtime.cancel_grace_ms / 1000.0),
            on_pid=lambda pid, aid=attempt_id: self._safe_record_pid(aid, pid),
            on_model_delta=self._model_delta,
        )
        request = ExecutionRequest(
            task_id=task["id"],
            attempt_id=attempt_id,
            workflow_id=task["workflow_id"],
            task_type=task["task_type"],
            role=task["role"],
            backend=task["backend"],
            config_version=task["config_version"],
            input=task["input"],
            input_artifacts=[i.to_dict() for i in materialized],
            workspace=ws,
            result_nonce=claim["result_nonce"],
            timeout_ms=int(task["timeout_ms"]),
            priority=float(task["priority"]),
            is_rework=bool(task["is_rework"]),
            budget_key=task.get("budget_key"),
            application_spec=self.cfg.application,
            application_config=self.cfg.application_config,
            python_paths=[str(p) for p in self.cfg.python_paths],
            limits={"max_artifact_bytes": self.cfg.quality.max_artifact_bytes},
        )
        active = ActiveAttempt(
            attempt_id=attempt_id,
            task=task,
            claim=claim,
            request=request,
            workspace=ws,
            backend=backend,
            control=control,
            started_monotonic=time.monotonic(),
        )
        self._claimed_count += 1
        self.store.mark_attempt_started(attempt_id, started_at_ms=self.store.now_ms(), refill_latency_ms=refill_ms)
        with self._active_lock:
            self.active[attempt_id] = active
        self._note_peaks()
        active.worker_thread = threading.Thread(target=self._worker_main, args=(active,), name=f"apr-worker-{attempt_id[-6:]}", daemon=True)
        active.monitor_thread = threading.Thread(target=self._monitor_main, args=(active,), name=f"apr-monitor-{attempt_id[-6:]}", daemon=True)
        active.worker_thread.start()
        active.monitor_thread.start()

    def _fail_claim_direct(self, claim: dict[str, Any], code: str, message: str, error_class: str, retryable: bool, backoff_ms: int) -> None:
        task = claim["task"]
        try:
            res = self.store.fail_attempt(
                claim["attempt_id"], claim["lease_token"], error_code=code, error_message=message,
                error_class=error_class, retryable=retryable, retry_backoff_ms=backoff_ms,
            )
            if res.get("retry_scheduled"):
                pass
            self._slot_released_ms = self.store.now_ms()
            self._plan_dirty = True
        except LeaseError:
            pass

    # ------------------------------------------------------------------ worker / monitor threads
    def _worker_main(self, active: ActiveAttempt) -> None:
        raw: RawExecutionResult
        with active.state_lock:
            if active.state == "starting":
                active.state = "running"
        self._note_peaks()
        try:
            raw = active.backend.execute(active.request, self.app, active.control)
            if not isinstance(raw, RawExecutionResult):
                raw = failure_result("BACKEND_CONTRACT_ERROR", "backend returned a non-ExecutionResult object", error_class="backend", retryable=False)
        except ExecutionCancelled as exc:
            raw = failure_result("WORKER_CANCELLED", str(exc), error_class="cancelled", retryable=True)
        except Exception as exc:
            raw = failure_result("BACKEND_EXCEPTION", f"{type(exc).__name__}: {exc}", error_class="backend", retryable=True)
        finished_wall = self.store.now_ms()
        if raw.worker_finished_at_ms is None:
            raw.worker_finished_at_ms = finished_wall
        active.raw_result = raw
        active.finished_at_ms = raw.worker_finished_at_ms
        active.result_ready_at_monotonic = time.monotonic()
        hook = self.test_hooks.get("after_worker_finished")
        if hook is not None:
            # Test-only fault injection: allows a real host process to die after the
            # durable worker outbox exists but before ingestion commits it.
            hook(active.attempt_id)
        with active.state_lock:
            active.state = "result_ready"
        self._note_peaks()
        self._result_queue.put(active.attempt_id)
        self._wake.set()

    def _monitor_main(self, active: ActiveAttempt) -> None:
        control = active.control
        task = active.task
        attempt_id = active.attempt_id
        hb_s = max(0.02, self.cfg.scheduler.heartbeat_interval_ms / 1000.0)
        next_hb = time.monotonic() + hb_s
        stop_started: float | None = None
        next_rss = time.monotonic()
        while not active.closed_event.is_set():
            nowm = time.monotonic()
            if not control.cancel_event.is_set() and nowm - active.started_monotonic >= int(task["timeout_ms"]) / 1000.0:
                control.request_stop("timeout", timed_out=True)
                stop_started = nowm
                self._best_effort_event("worker.timeout_detected", task_id=task["id"], attempt_id=attempt_id, role=task["role"], workflow_id=task["workflow_id"], data={"timeout_ms": int(task["timeout_ms"])})
            if nowm >= next_hb:
                try:
                    ok = self.store.heartbeat(attempt_id, active.claim["lease_token"], self.cfg.scheduler.lease_ms)
                    if not ok and not control.lease_lost:
                        control.request_stop("lease_lost", lease_lost=True)
                        stop_started = stop_started or nowm
                        self._best_effort_event("worker.lease_lost", task_id=task["id"], attempt_id=attempt_id, role=task["role"], workflow_id=task["workflow_id"], data={})
                except StorageUnavailableError:
                    pass
                except Exception:
                    pass
                next_hb = nowm + max(0.02, hb_s / 2.0 if control.cancel_event.is_set() else hb_s)
            if nowm >= next_rss and control.pid:
                info = sample_process_tree(control.pid)
                if info.get("rss_bytes") is not None:
                    active.peak_rss_bytes = max(int(active.peak_rss_bytes or 0), int(info["rss_bytes"]))
                if info.get("cpu_ms") is not None:
                    active.cpu_ms = float(info["cpu_ms"])
                next_rss = nowm + 0.1
            if control.cancel_event.is_set():
                if stop_started is None:
                    stop_started = nowm
                if nowm - stop_started >= control.grace_seconds:
                    try:
                        control.kill_now()
                    except Exception:
                        pass
            active.closed_event.wait(0.02)

    # ------------------------------------------------------------------ ingestion
    def _pump_results(self) -> None:
        while True:
            try:
                attempt_id = self._result_queue.get_nowait()
            except queue.Empty:
                break
            active = self.active.get(attempt_id)
            if active is None:
                continue
            with active.state_lock:
                if active.state != "result_ready":
                    continue
                active.state = "awaiting_ingest"
            self._note_peaks()
            try:
                self._process_finished(active)
            except StorageUnavailableError:
                with active.state_lock:
                    active.state = "result_ready"
                if attempt_id not in self._deferred_results:
                    self._deferred_results.append(attempt_id)
                self._retry_after_monotonic = time.monotonic() + 0.05
                self._best_effort_local_log("db_busy", f"deferring ingestion for {attempt_id}")
        self._maybe_sample(force=False)

    def _retry_deferred_results(self, loop_now: float) -> None:
        if not self._deferred_results or loop_now < self._retry_after_monotonic:
            return
        pending = list(self._deferred_results)
        self._deferred_results.clear()
        for attempt_id in pending:
            active = self.active.get(attempt_id)
            if active is None:
                continue
            with active.state_lock:
                if active.state not in ("result_ready", "awaiting_ingest"):
                    continue
                active.state = "awaiting_ingest"
            try:
                self._process_finished(active)
            except StorageUnavailableError:
                with active.state_lock:
                    active.state = "result_ready"
                self._deferred_results.append(attempt_id)
                self._retry_after_monotonic = time.monotonic() + 0.05

    def _best_effort_local_log(self, name: str, message: str) -> None:
        try:
            with open(self.cfg.log_dir / "runtime-local.log", "a", encoding="utf-8") as f:
                f.write(canonical_json({"ts_ms": int(time.time() * 1000), "kind": name, "message": message}) + "\n")
        except Exception:
            pass

    def _prepare_ingest(self, task: dict[str, Any], attempt_id: str, raw: RawExecutionResult, workspace: Path):
        staged: list[dict[str, Any]] = []
        prepared_artifacts: list[dict[str, Any]] = []
        seen_keys: set[str] = set()
        try:
            for spec in raw.artifacts:
                if spec.logical_key in seen_keys:
                    raise ValidationError("DUPLICATE_ARTIFACT_KEY", f"artifact logical_key {spec.logical_key!r} declared twice")
                seen_keys.add(spec.logical_key)
                digest, size = self.artifacts.ingest_file(workspace, spec.path, declared_sha256=spec.declared_sha256)
                staged_item = {
                    "logical_key": spec.logical_key, "kind": spec.kind, "schema_version": spec.schema_version,
                    "media_type": spec.media_type, "base_version_id": spec.base_version_id, "metadata": dict(spec.metadata or {}),
                    "digest": digest, "size_bytes": size, "source_path": spec.path,
                }
                staged.append(staged_item)
                prepared_artifacts.append({k: staged_item[k] for k in ("logical_key", "kind", "schema_version", "media_type", "base_version_id", "metadata", "digest", "size_bytes")})
        except (ValidationError, IntegrityError) as exc:
            return staged, prepared_artifacts, [], ValidationOutcome.rejected(exc.message, code=exc.code, error_class="contract" if isinstance(exc, ValidationError) else "permanent")
        review_dicts = [
            {
                "gate": r.gate, "artifact_version_id": r.artifact_version_id, "artifact_digest": r.artifact_digest,
                "verdict": r.verdict, "criteria_version": r.criteria_version, "findings": list(r.findings or []),
            }
            for r in raw.reviews
        ]
        vctx = ValidationContext(
            self.store, self.artifacts, task=task, inputs=self.store.task_input_artifacts(task["id"]),
            max_text_bytes=self.cfg.quality.max_validation_text_bytes,
        )
        try:
            outcome = self.app.validate(vctx, task, raw, staged)
            if outcome is None:
                outcome = ValidationOutcome.passed()
        except Exception as exc:
            outcome = ValidationOutcome.rejected(f"validator exception: {type(exc).__name__}: {exc}", code="VALIDATOR_EXCEPTION", error_class="contract", retryable=False)
        return staged, prepared_artifacts, review_dicts, outcome

    def _backoff_for(self, task: dict[str, Any], retryable: bool) -> int:
        if not retryable:
            return 0
        s = self.cfg.scheduler
        return backoff_delay_ms(
            s.retry_base_delay_ms, s.retry_factor, s.retry_max_delay_ms, int(task["attempts"]),
            s.retry_jitter_fraction, seed=task["id"],
        )

    def _process_finished(self, active: ActiveAttempt) -> None:
        raw = active.raw_result
        if raw is None:
            return
        task = active.task
        attempt_id = active.attempt_id
        control = active.control
        token = active.claim["lease_token"]
        now_ms = self.store.now_ms()
        wall_ms = int(max(0.0, time.monotonic() - active.started_monotonic) * 1000)
        # Refresh OS resource sample while the process handle may still exist.
        if control.pid:
            info = sample_process_tree(control.pid)
            if info.get("rss_bytes") is not None:
                active.peak_rss_bytes = max(int(active.peak_rss_bytes or 0), int(info["rss_bytes"]))
            if info.get("cpu_ms") is not None:
                active.cpu_ms = float(info["cpu_ms"])
        if control.lease_lost:
            self._best_effort_event("ingest.discarded_lease_lost", task_id=task["id"], attempt_id=attempt_id, role=task["role"], workflow_id=task["workflow_id"], data={})
            self._close_active(active)
            self._recover_expired_outbox()
            self._plan_dirty = True
            return
        if control.timed_out:
            retryable = "timeout" in self.cfg.scheduler.retryable_classes
            self._fail_active(
                active, error_code="TASK_TIMEOUT", error_message=f"worker exceeded timeout_ms={int(task['timeout_ms'])}",
                error_class="timeout", retryable=retryable, backoff_ms=self._backoff_for(task, retryable),
                usage=Usage.unavailable(), wall_ms=wall_ms,
                diagnostics={"timed_out": True, "worker_finished_at_ms": raw.worker_finished_at_ms, **raw.diagnostics},
            )
            return
        if control.cancel_event.is_set():
            self._fail_active(
                active, error_code="HOST_CANCELLED", error_message=f"worker cancelled by host: {control.reason or 'drain'}",
                error_class="resource", retryable=True, backoff_ms=0, usage=raw.usage, wall_ms=wall_ms,
                diagnostics=raw.diagnostics, worker_finished_at_ms=raw.worker_finished_at_ms,
            )
            return
        if not raw.ok:
            error_class = raw.error_class if raw.error_class in ERROR_CLASSES else "permanent"
            retryable = raw.retryable if raw.retryable is not None else (error_class in self.cfg.scheduler.retryable_classes)
            self._fail_active(
                active, error_code=raw.error_code or "WORKER_FAILED", error_message=raw.error_message or "worker reported failure",
                error_class=error_class, retryable=retryable, backoff_ms=self._backoff_for(task, retryable),
                usage=raw.usage, wall_ms=wall_ms, diagnostics=raw.diagnostics, worker_finished_at_ms=raw.worker_finished_at_ms,
            )
            return
        staged, prepared_artifacts, review_dicts, outcome = self._prepare_ingest(task, attempt_id, raw, active.workspace)
        if outcome is not None and not outcome.ok:
            self._fail_active(
                active, error_code=outcome.code, error_message=outcome.message, error_class=outcome.error_class,
                retryable=bool(outcome.retryable), backoff_ms=self._backoff_for(task, bool(outcome.retryable)),
                usage=raw.usage, wall_ms=wall_ms, diagnostics={**raw.diagnostics, "validation": outcome.details},
                worker_finished_at_ms=raw.worker_finished_at_ms,
            )
            return
        blob_sizes = {a["digest"]: int(a["size_bytes"]) for a in staged}
        try:
            res = self.store.complete_attempt(
                attempt_id, token, result=raw.result, artifacts=prepared_artifacts, reviews=review_dicts,
                usage=raw.usage, blob_sizes=blob_sizes, wall_ms=wall_ms, peak_rss_bytes=active.peak_rss_bytes,
                cpu_ms=active.cpu_ms, diagnostics=raw.diagnostics, worker_finished_at_ms=raw.worker_finished_at_ms,
                now_ms=now_ms,
            )
        except (LeaseExpired, LeaseMismatch):
            self._best_effort_event("ingest.discarded_stale_lease", task_id=task["id"], attempt_id=attempt_id, role=task["role"], workflow_id=task["workflow_id"], data={})
            self._close_active(active)
            self._recover_expired_outbox()
            self._plan_dirty = True
            return
        except ArtifactConflict as exc:
            self._fail_active(
                active, error_code=exc.code, error_message=exc.message, error_class="conflict", retryable=False, backoff_ms=0,
                usage=raw.usage, wall_ms=wall_ms, diagnostics=raw.diagnostics, worker_finished_at_ms=raw.worker_finished_at_ms,
            )
            return
        except StateError as exc:
            if exc.code == "ALREADY_COMMITTED":
                self._close_active(active, cleanup_success=True)
                return
            self._fail_active(
                active, error_code=exc.code, error_message=exc.message, error_class="backend", retryable=False, backoff_ms=0,
                usage=raw.usage, wall_ms=wall_ms, diagnostics=raw.diagnostics, worker_finished_at_ms=raw.worker_finished_at_ms,
            )
            return
        except ValidationError as exc:
            self._fail_active(
                active, error_code=exc.code, error_message=exc.message, error_class="contract", retryable=False, backoff_ms=0,
                usage=raw.usage, wall_ms=wall_ms, diagnostics=raw.diagnostics, worker_finished_at_ms=raw.worker_finished_at_ms,
            )
            return
        self._completed_count += 1
        self._slot_released_ms = self.store.now_ms()
        self._plan_dirty = True
        self._last_blocked = None
        self._close_active(active, cleanup_success=True)

    def _fail_active(
        self, active: ActiveAttempt, *, error_code: str, error_message: str, error_class: str, retryable: bool,
        backoff_ms: int, usage: Usage | None, wall_ms: int | None, diagnostics: dict[str, Any] | None = None,
        worker_finished_at_ms: int | None = None,
    ) -> None:
        task = active.task
        try:
            self.store.fail_attempt(
                active.attempt_id, active.claim["lease_token"], error_code=error_code, error_message=error_message,
                error_class=error_class, retryable=retryable, retry_backoff_ms=backoff_ms, usage=usage or Usage.unavailable(),
                wall_ms=wall_ms, peak_rss_bytes=active.peak_rss_bytes, cpu_ms=active.cpu_ms, diagnostics=diagnostics,
                worker_finished_at_ms=worker_finished_at_ms or active.finished_at_ms,
            )
            self._failed_attempt_count += 1
        except (LeaseExpired, LeaseMismatch):
            self._best_effort_event("fail.discarded_stale_lease", task_id=task["id"], attempt_id=active.attempt_id, role=task["role"], workflow_id=task["workflow_id"], data={})
            self._close_active(active)
            self._recover_expired_outbox()
            self._plan_dirty = True
            return
        self._slot_released_ms = self.store.now_ms()
        self._plan_dirty = True
        self._last_blocked = None
        self._close_active(active)

    def _close_active(self, active: ActiveAttempt, *, cleanup_success: bool = False) -> None:
        with active.state_lock:
            if active.state == "closed":
                return
            active.state = "closed"
        active.closed_event.set()
        with self._active_lock:
            self.active.pop(active.attempt_id, None)
        self._note_peaks()
        # Join monitor briefly; worker thread has already finished when state is result_ready.
        if active.monitor_thread is not None and active.monitor_thread.is_alive() and active.monitor_thread is not threading.current_thread():
            active.monitor_thread.join(timeout=0.3)
        if cleanup_success and not self.cfg.runtime.keep_successful_workspaces:
            self._remove_workspace(active.workspace)

    def _remove_workspace(self, path: Path) -> None:
        try:
            def onerror(func, p, exc_info):
                try:
                    os.chmod(p, 0o700)
                    func(p)
                except Exception:
                    pass

            shutil.rmtree(path, onerror=onerror)
        except OSError:
            pass

    # ------------------------------------------------------------------ outbox recovery
    def _recover_expired_outbox(self) -> None:
        try:
            now = self.store.now_ms()
            expired = self.store.list_expired_attempts(now)
        except StorageUnavailableError:
            return
        for a in expired:
            aid = a["id"]
            tid = a["task_id"]
            ws = self.artifacts.work_root / aid
            task = self.store.get_task(tid)
            if task is None or task["status"] != "running" or task.get("current_attempt_id") != aid:
                continue
            try:
                parsed = load_manifest_file(ws, task_id=tid, attempt_id=aid, expected_nonce_hash=a["result_nonce_hash"])
            except ValidationError as exc:
                self._best_effort_event("outbox.invalid", task_id=tid, attempt_id=aid, data={"error": f"{exc.code}: {exc.message}"[:500]})
                try:
                    if self.store.abandon_expired_attempt(aid, self.store.now_ms()):
                        self._slot_released_ms = self.store.now_ms()
                        self._plan_dirty = True
                except StorageUnavailableError:
                    pass
                continue
            except Exception as exc:
                self._best_effort_event("outbox.invalid", task_id=tid, attempt_id=aid, data={"error": f"{type(exc).__name__}: {exc}"[:500]})
                try:
                    self.store.abandon_expired_attempt(aid, self.store.now_ms())
                    self._plan_dirty = True
                except StorageUnavailableError:
                    pass
                continue
            now = self.store.now_ms()
            if not parsed.ok:
                error_class = parsed.error_class if parsed.error_class in ERROR_CLASSES else "permanent"
                retryable = parsed.retryable if parsed.retryable is not None else (error_class in self.cfg.scheduler.retryable_classes)
                try:
                    self.store.fail_attempt(
                        aid, None, error_code=parsed.error_code or "WORKER_FAILED", error_message=parsed.error_message or "worker failure from outbox",
                        error_class=error_class, retryable=retryable, retry_backoff_ms=self._backoff_for(task, retryable),
                        usage=parsed.usage, diagnostics=parsed.diagnostics, worker_finished_at_ms=parsed.worker_finished_at_ms,
                        now_ms=now, from_recovery=True,
                    )
                    self._best_effort_event("outbox.failure_adopted", task_id=tid, attempt_id=aid, data={"error_code": parsed.error_code})
                    self._slot_released_ms = self.store.now_ms()
                    self._plan_dirty = True
                except (LeaseError, StateError):
                    pass
                except StorageUnavailableError:
                    pass
                continue
            staged, prepared_artifacts, review_dicts, outcome = self._prepare_ingest(task, aid, parsed, ws)
            if outcome is not None and not outcome.ok:
                try:
                    self.store.fail_attempt(
                        aid, None, error_code=outcome.code, error_message=outcome.message, error_class=outcome.error_class,
                        retryable=bool(outcome.retryable), retry_backoff_ms=self._backoff_for(task, bool(outcome.retryable)),
                        usage=parsed.usage, diagnostics=parsed.diagnostics, worker_finished_at_ms=parsed.worker_finished_at_ms,
                        now_ms=now, from_recovery=True,
                    )
                    self._best_effort_event("outbox.result_rejected", task_id=tid, attempt_id=aid, data={"code": outcome.code})
                    self._slot_released_ms = self.store.now_ms()
                    self._plan_dirty = True
                except (LeaseError, StateError):
                    pass
                except StorageUnavailableError:
                    pass
                continue
            blob_sizes = {x["digest"]: int(x["size_bytes"]) for x in staged}
            try:
                res = self.store.complete_attempt(
                    aid, None, result=parsed.result, artifacts=prepared_artifacts, reviews=review_dicts, usage=parsed.usage,
                    blob_sizes=blob_sizes, diagnostics=parsed.diagnostics, worker_finished_at_ms=parsed.worker_finished_at_ms,
                    now_ms=now, from_recovery=True,
                )
            except (LeaseError, StateError):
                continue
            except (ArtifactConflict, ValidationError) as exc:
                try:
                    self.store.fail_attempt(
                        aid, None, error_code=exc.code, error_message=exc.message, error_class="conflict" if isinstance(exc, ArtifactConflict) else "contract",
                        retryable=False, usage=parsed.usage, diagnostics=parsed.diagnostics,
                        worker_finished_at_ms=parsed.worker_finished_at_ms, now_ms=now, from_recovery=True,
                    )
                    self._slot_released_ms = self.store.now_ms()
                    self._plan_dirty = True
                except (LeaseError, StateError):
                    pass
                continue
            except StorageUnavailableError:
                continue
            self._recovered_from_outbox += 1
            self._completed_count += 1
            self._slot_released_ms = self.store.now_ms()
            self._plan_dirty = True
            self._best_effort_event("task.recovered_from_outbox", task_id=tid, attempt_id=aid, role=task["role"], workflow_id=task["workflow_id"], data={"artifacts": len(prepared_artifacts), "idempotent": bool(res.get("idempotent"))})
            if not self.cfg.runtime.keep_successful_workspaces:
                self._remove_workspace(ws)

    # ------------------------------------------------------------------ telemetry
    def _sample_now(self) -> dict[str, Any]:
        now_ms = self.store.now_ms()
        try:
            counts = self.store.task_plan_counts()
            ready = self.store._read(lambda conn: self.store._ready_rows(conn, now_ms))
        except StorageUnavailableError:
            counts = {"by_status": {}, "by_role": {}}
            ready = []
        with self._active_lock:
            active_items = list(self.active.values())
        active_workers = 0
        awaiting = 0
        role_running: dict[str, int] = {}
        for a in active_items:
            with a.state_lock:
                state = a.state
            if state in ("starting", "running"):
                active_workers += 1
                role = a.task["role"]
                role_running[role] = role_running.get(role, 0) + 1
            elif state in ("result_ready", "awaiting_ingest"):
                awaiting += 1
        with self._model_lock:
            inflight = self._inflight_model_calls
        sample = {
            "ts_ms": now_ms,
            "configured_max_running": self.cfg.scheduler.max_running,
            "db_running": int(counts["by_status"].get("running", 0)),
            "active_workers": active_workers,
            "awaiting_ingest": awaiting,
            "inflight_model_calls": inflight,
            "ready_pending": len(ready),
            "role_running": role_running,
            "process_rss_bytes": sample_process_tree(os.getpid()).get("rss_bytes"),
        }
        return sample

    def _maybe_sample(self, *, force: bool) -> None:
        if not force and self._sampler_thread is not None and self._sampler_thread.is_alive():
            return
        nowm = time.monotonic()
        interval = self.cfg.runtime.metrics_interval_ms / 1000.0
        active_count = len(self.active)
        state_changed = active_count != self._last_active_count_for_sample
        if not force and nowm - self._last_sample_monotonic < interval:
            if not (state_changed and nowm - self._last_sample_monotonic >= min(0.02, interval / 2.0)):
                return
        sample = self._sample_now()
        try:
            self.store.record_metrics_sample(sample, ts_ms=sample["ts_ms"])
            self._last_sample_monotonic = nowm
            self._last_active_count_for_sample = active_count
        except StorageUnavailableError:
            pass

    def _sampler_loop(self) -> None:
        """Independent telemetry thread so observations include blocking ingest periods."""
        interval = max(0.01, self.cfg.runtime.metrics_interval_ms / 1000.0)
        while not self._sampler_stop.wait(interval):
            try:
                self._note_peaks()
                sample = self._sample_now()
                self.store.record_metrics_sample(sample, ts_ms=sample["ts_ms"])
                self._last_sample_monotonic = time.monotonic()
            except StorageUnavailableError:
                pass
            except Exception:
                pass
