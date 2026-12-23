"""Backend adapter contract and execution-control primitives."""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..errors import ExecutionCancelled
from ..model import RawExecutionResult
from ..proc import terminate_process_tree


@dataclass(frozen=True)
class BackendCapabilities:
    fresh_process: bool
    reports_usage: str
    cancellable: bool
    structured_output: str
    maintenance_hook: bool = False
    tracks_inflight_model_calls: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "fresh_process": self.fresh_process,
            "reports_usage": self.reports_usage,
            "cancellable": self.cancellable,
            "structured_output": self.structured_output,
            "maintenance_hook": self.maintenance_hook,
            "tracks_inflight_model_calls": self.tracks_inflight_model_calls,
        }


class RunControl:
    """Cancellation/timeout signal shared between the host monitor and a worker."""

    def __init__(self, *, grace_seconds: float = 1.0, on_pid=None, on_model_delta=None):
        self.cancel_event = threading.Event()
        self.reason: str | None = None
        self.timed_out = False
        self.lease_lost = False
        self.grace_seconds = float(grace_seconds)
        self.pid: int | None = None
        self._on_pid = on_pid
        self._on_model_delta = on_model_delta
        self._model_active = 0
        self._lock = threading.Lock()
        self._stop_monotonic: float | None = None

    def set_pid(self, pid: int) -> None:
        with self._lock:
            self.pid = int(pid)
        if self._on_pid is not None:
            try:
                self._on_pid(int(pid))
            except Exception:
                pass

    def request_stop(self, reason: str, *, timed_out: bool = False, lease_lost: bool = False) -> None:
        with self._lock:
            if self.reason is None:
                self.reason = reason
            if timed_out:
                self.timed_out = True
            if lease_lost:
                self.lease_lost = True
            if self._stop_monotonic is None:
                self._stop_monotonic = time.monotonic()
        self.cancel_event.set()

    def kill_now(self) -> None:
        if self.pid:
            terminate_process_tree(self.pid, grace_seconds=0.0, force=True)

    def model_call_started(self) -> None:
        self._model_active += 1
        if self._on_model_delta is not None:
            self._on_model_delta(1)

    def model_call_ended(self) -> None:
        self._model_active = max(0, self._model_active - 1)
        if self._on_model_delta is not None:
            self._on_model_delta(-1)


@dataclass
class ExecutionRequest:
    task_id: str
    attempt_id: str
    workflow_id: str
    task_type: str
    role: str
    backend: str
    config_version: str
    input: dict[str, Any]
    input_artifacts: list[dict[str, Any]]
    workspace: Path
    result_nonce: str
    timeout_ms: int
    priority: float = 50.0
    is_rework: bool = False
    budget_key: str | None = None
    application_spec: str = ""
    application_config: dict[str, Any] = field(default_factory=dict)
    python_paths: list[str] = field(default_factory=list)
    limits: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "protocol_version": 1,
            "task_id": self.task_id,
            "attempt_id": self.attempt_id,
            "workflow_id": self.workflow_id,
            "task_type": self.task_type,
            "role": self.role,
            "backend": self.backend,
            "config_version": self.config_version,
            "input": self.input,
            "input_artifacts": self.input_artifacts,
            "result_nonce": self.result_nonce,
            "timeout_ms": self.timeout_ms,
            "priority": self.priority,
            "is_rework": self.is_rework,
            "budget_key": self.budget_key,
            "application_spec": self.application_spec,
            "application_config": self.application_config,
            "python_paths": self.python_paths,
            "limits": self.limits,
        }


class Backend:
    type: str = "base"

    def __init__(self, name: str, spec: dict[str, Any], *, config_dir: Path | None = None):
        self.name = name
        self.spec = dict(spec)
        self.config_dir = config_dir

    def capabilities(self) -> BackendCapabilities:
        raise NotImplementedError

    def execute(self, request: ExecutionRequest, app, control: RunControl) -> RawExecutionResult:
        raise NotImplementedError

    def maintenance(self, ctx) -> dict[str, Any]:
        return {"hook": f"{self.name}.maintenance", "status": "noop"}
