"""Planning, handler and validation contexts exposed to application adapters."""
from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any

from .errors import ExecutionCancelled, ValidationError, WorkerFailure
from .model import ArtifactSpec, RawExecutionResult, ReviewProposal, TaskProposal, Usage
from .util import canonical_json, hash_json


class PlanningContext:
    """Deterministic planning surface over durable state.

    The application proposes idempotent tasks and submission requests. Admission,
    dependency validation and transaction boundaries remain in the runtime/store.
    """

    def __init__(self, store, app, *, workflow_id: str, default_backend: str, allowed_backends: set[str], app_config: dict[str, Any]):
        self.store = store
        self.app = app
        self.workflow_id = workflow_id
        self.default_backend = default_backend
        self.allowed_backends = set(allowed_backends)
        self.app_config = app_config
        self._proposals: list[TaskProposal] = []
        self._submission_actions: list[dict[str, str]] = []

    def propose_task(
        self,
        *,
        dedup_key: str,
        task_type: str,
        role: str,
        input: dict[str, Any] | None = None,
        backend: str | None = None,
        priority: float = 50,
        depends_on: list[str] | None = None,
        input_artifacts: list[dict[str, Any]] | None = None,
        max_attempts: int = 3,
        timeout_ms: int = 60_000,
        budget_key: str | None = None,
        estimated_tokens: int = 0,
        is_rework: bool = False,
    ) -> str:
        backend_name = backend or self.default_backend
        if backend_name not in self.allowed_backends:
            raise ValidationError("UNKNOWN_BACKEND", f"task {dedup_key!r} requests unconfigured backend {backend_name!r}")
        if not dedup_key or not task_type or not role:
            raise ValidationError("INVALID_TASK", "dedup_key, task_type and role are required")
        p = TaskProposal(
            dedup_key=dedup_key,
            task_type=task_type,
            role=role,
            backend=backend_name,
            input=dict(input or {}),
            depends_on=list(depends_on or []),
            input_artifacts=list(input_artifacts or []),
            priority=float(priority),
            max_attempts=int(max_attempts),
            timeout_ms=int(timeout_ms),
            budget_key=budget_key,
            estimated_tokens=int(estimated_tokens),
            is_rework=bool(is_rework),
        )
        self._proposals.append(p)
        return dedup_key

    def request_submission(self, logical_key: str, artifact_version_id: str, submission_key: str | None = None) -> None:
        self._submission_actions.append(
            {
                "logical_key": logical_key,
                "artifact_version_id": artifact_version_id,
                "submission_key": submission_key or f"submission:{logical_key}:{artifact_version_id}",
            }
        )

    # ---- read-only queries -------------------------------------------------
    def get_task(self, dedup_key: str) -> dict[str, Any] | None:
        return self.store.get_task_by_key(self.workflow_id, dedup_key)

    def get_task_by_id(self, task_id: str) -> dict[str, Any] | None:
        return self.store.get_task(task_id)

    def list_tasks(self, *, status: str | None = None, task_type: str | None = None, role: str | None = None) -> list[dict[str, Any]]:
        return self.store.list_tasks(workflow_id=self.workflow_id, status=status, task_type=task_type, role=role)

    def task_input_artifacts(self, task_id: str) -> list[dict[str, Any]]:
        return self.store.task_input_artifacts(task_id)

    def task_dependency_keys(self, task_id: str) -> list[str]:
        return self.store.task_dependency_keys(task_id)

    def head(self, logical_key: str) -> dict[str, Any] | None:
        return self.store.get_head(logical_key)

    def version(self, artifact_version_id: str) -> dict[str, Any] | None:
        return self.store.get_artifact_version(artifact_version_id)

    def versions(self, logical_key: str) -> list[dict[str, Any]]:
        return self.store.list_versions(logical_key)

    def latest_review(self, artifact_version_id: str, gate: str) -> dict[str, Any] | None:
        return self.store.latest_review(artifact_version_id, gate)

    def reviews(self, artifact_version_id: str, gate: str | None = None) -> list[dict[str, Any]]:
        return self.store.list_reviews(artifact_version_id, gate)

    def submission_for_version(self, artifact_version_id: str) -> dict[str, Any] | None:
        return self.store.get_submission_for_version(artifact_version_id)

    def submissions(self) -> list[dict[str, Any]]:
        return self.store.list_submissions()

    def count_tasks(self, *, status: str | None = None, role: str | None = None, task_type: str | None = None) -> int:
        return len(self.list_tasks(status=status, role=role, task_type=task_type))


class HandlerContext:
    """Workspace-scoped handler API shared by MockBackend and isolated process workers."""

    def __init__(self, request: dict[str, Any], workspace: str | Path, *, application_config: dict[str, Any] | None = None, control=None):
        self.request = request
        self.task_id: str = str(request["task_id"])
        self.attempt_id: str = str(request["attempt_id"])
        self.workflow_id: str = str(request.get("workflow_id") or "main")
        self.task_type: str = str(request["task_type"])
        self.role: str = str(request["role"])
        self.backend: str = str(request.get("backend") or "")
        self.input: dict[str, Any] = dict(request.get("input") or {})
        self.nonce: str = str(request["result_nonce"])
        self.workspace = Path(workspace).resolve()
        self.application_config = dict(application_config or {})
        self.control = control
        self.limits = dict(request.get("limits") or {})
        self.inputs: list[dict[str, Any]] = list(request.get("input_artifacts") or [])
        self.result: dict[str, Any] = {}
        self.usage: Usage = Usage.unavailable()
        self._artifacts: list[ArtifactSpec] = []
        self._reviews: list[ReviewProposal] = []
        self._artifact_keys: set[str] = set()
        self._filenames: set[str] = set()

    def input_by_name(self, name: str) -> dict[str, Any]:
        for item in self.inputs:
            if item.get("name") == name:
                return item
        raise KeyError(f"unknown input artifact slot: {name}")

    def _input_path(self, name: str) -> Path:
        item = self.input_by_name(name)
        rel = str(item.get("path") or "")
        p = (self.workspace / rel).resolve()
        if not p.is_relative_to(self.workspace):
            raise ValidationError("INVALID_INPUT_PATH", f"input path for {name!r} escapes workspace")
        return p

    def read_input_bytes(self, name: str) -> bytes:
        return self._input_path(name).read_bytes()

    def read_input_text(self, name: str) -> str:
        return self.read_input_bytes(name).decode("utf-8")

    def read_input_json(self, name: str) -> Any:
        return json.loads(self.read_input_text(name))

    def write_artifact(
        self,
        logical_key: str,
        content: Any,
        *,
        kind: str,
        schema_version: str,
        filename: str | None = None,
        media_type: str | None = None,
        base_version_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ArtifactSpec:
        if not logical_key or logical_key in self._artifact_keys:
            raise ValidationError("DUPLICATE_ARTIFACT_KEY", f"invalid or duplicate logical_key {logical_key!r}")
        if isinstance(content, (dict, list)):
            data = (json.dumps(content, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
            media_type = media_type or "application/json"
            ext = ".json"
        elif isinstance(content, str):
            data = content.encode("utf-8")
            media_type = media_type or "text/plain"
            ext = ".txt"
        elif isinstance(content, (bytes, bytearray)):
            data = bytes(content)
            media_type = media_type or "application/octet-stream"
            ext = ".bin"
        else:
            raise ValidationError("INVALID_ARTIFACT_CONTENT", "artifact content must be dict/list/str/bytes")
        max_bytes = int(self.limits.get("max_artifact_bytes") or 16 * 1024 * 1024)
        if not data:
            raise ValidationError("EMPTY_ARTIFACT", "artifact content cannot be empty")
        if len(data) > max_bytes:
            raise ValidationError("ARTIFACT_TOO_LARGE", f"artifact content exceeds {max_bytes} bytes")
        if filename:
            base = Path(filename).name
            if not base or base in (".", ".."):
                raise ValidationError("INVALID_ARTIFACT_FILENAME", f"invalid filename {filename!r}")
        else:
            slug = re.sub(r"[^a-zA-Z0-9_.-]+", "_", logical_key).strip("._") or "artifact"
            base = slug[:80] + ext
            if not base.lower().endswith(ext):
                base += ext
        final_name = base
        i = 1
        while final_name in self._filenames:
            final_name = f"{Path(base).stem}_{i}{Path(base).suffix}"
            i += 1
        self._filenames.add(final_name)
        out_dir = self.workspace / "artifacts"
        out_dir.mkdir(parents=True, exist_ok=True)
        target = out_dir / final_name
        tmp = out_dir / f".{final_name}.{self.attempt_id}.tmp"
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            import os

            os.fsync(f.fileno())
        os.replace(tmp, target)
        rel = target.relative_to(self.workspace).as_posix()
        spec = ArtifactSpec(
            logical_key=logical_key,
            kind=kind,
            schema_version=schema_version,
            path=rel,
            media_type=media_type,
            base_version_id=base_version_id,
            metadata=dict(metadata or {}),
        )
        self._artifacts.append(spec)
        self._artifact_keys.add(logical_key)
        return spec

    def set_result(self, result: dict[str, Any] | None = None, **kwargs: Any) -> None:
        if result is not None:
            if not isinstance(result, dict):
                raise ValidationError("INVALID_RESULT", "result must be a JSON object")
            self.result = dict(result)
        self.result.update(kwargs)

    def set_usage(self, usage: Usage) -> None:
        if not isinstance(usage, Usage):
            raise ValidationError("INVALID_USAGE", "set_usage expects a Usage instance")
        self.usage = usage

    def add_review(self, input_name: str, *, gate: str, verdict: str, criteria_version: str, findings: list[Any] | None = None) -> None:
        item = self.input_by_name(input_name)
        self._reviews.append(
            ReviewProposal(
                gate=gate,
                artifact_version_id=str(item["artifact_version_id"]),
                artifact_digest=str(item["digest"]),
                verdict=verdict,
                criteria_version=criteria_version,
                findings=list(findings or []),
            )
        )

    def fail(self, code: str, message: str = "", *, error_class: str = "permanent", retryable: bool | None = None) -> None:
        raise WorkerFailure(code, message, error_class=error_class, retryable=retryable)

    def check_cancelled(self) -> None:
        if self.control is not None and self.control.cancel_event.is_set():
            raise ExecutionCancelled(self.control.reason or "cancelled")

    def sleep(self, seconds: float) -> None:
        self.check_cancelled()
        if self.control is not None:
            self.control.cancel_event.wait(max(0.0, float(seconds)))
            self.check_cancelled()
        else:
            time.sleep(max(0.0, float(seconds)))
        self.check_cancelled()

    def manifest(self, *, ok: bool = True, error: dict[str, Any] | None = None) -> dict[str, Any]:
        usage_obj = self.usage if isinstance(self.usage, Usage) else Usage.unavailable()
        payload: dict[str, Any] = {
            "protocol_version": 1,
            "task_id": self.task_id,
            "attempt_id": self.attempt_id,
            "nonce": self.nonce,
            "ok": bool(ok),
            "result": self.result if ok else {},
            "usage": usage_obj.to_dict(),
            "artifacts": [
                {
                    "logical_key": a.logical_key,
                    "kind": a.kind,
                    "schema_version": a.schema_version,
                    "media_type": a.media_type,
                    "path": a.path,
                    "base_version_id": a.base_version_id,
                    "metadata": a.metadata,
                    "declared_sha256": a.declared_sha256,
                }
                for a in self._artifacts
            ],
            "reviews": [
                {
                    "gate": r.gate,
                    "artifact_version_id": r.artifact_version_id,
                    "artifact_digest": r.artifact_digest,
                    "verdict": r.verdict,
                    "criteria_version": r.criteria_version,
                    "findings": r.findings,
                }
                for r in self._reviews
            ],
            "finished_at_ms": int(time.time() * 1000),
        }
        if error is not None:
            payload["error"] = error
        return payload


class ValidationContext:
    """Read-only pre-commit validation surface exposed to Application.validate()."""

    def __init__(self, store, artifacts, *, task: dict[str, Any], inputs: list[dict[str, Any]], max_text_bytes: int):
        self.store = store
        self.artifacts = artifacts
        self.task = task
        self.inputs = inputs
        self.max_text_bytes = int(max_text_bytes)

    def blob_bytes(self, digest: str, *, max_bytes: int | None = None) -> bytes:
        return self.artifacts.read_bytes(digest, max_bytes=max_bytes if max_bytes is not None else self.max_text_bytes)

    def blob_text(self, digest: str, *, max_bytes: int | None = None) -> str:
        return self.artifacts.read_text(digest, max_bytes=max_bytes if max_bytes is not None else self.max_text_bytes)

    def blob_json(self, digest: str, *, max_bytes: int | None = None) -> Any:
        return self.artifacts.read_json(digest, max_bytes=max_bytes if max_bytes is not None else self.max_text_bytes)

    def staged_json(self, staged_item: dict[str, Any]) -> Any:
        return self.blob_json(str(staged_item["digest"]))

    def head(self, logical_key: str) -> dict[str, Any] | None:
        return self.store.get_head(logical_key)

    def version(self, version_id: str) -> dict[str, Any] | None:
        return self.store.get_artifact_version(version_id)


def run_plan_cycle(store, app, *, workflow_id: str, config_version: str, default_backend: str, allowed_backends: set[str], app_config: dict[str, Any], role_wip_limits=None, max_pending=None) -> dict[str, Any]:
    """Run one deterministic planning pass, atomically enqueue and evaluate submissions."""
    ctx = PlanningContext(store, app, workflow_id=workflow_id, default_backend=default_backend, allowed_backends=allowed_backends, app_config=app_config)
    app.plan(ctx)
    plan_result = {"created": [], "skipped": [], "existing": [], "tasks": {}}
    if ctx._proposals:
        plan_result = store.apply_plan(workflow_id, config_version, ctx._proposals, role_wip_limits=role_wip_limits, max_pending=max_pending)
    submitted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for action in ctx._submission_actions:
        logical_key = action["logical_key"]
        version_id = action["artifact_version_id"]
        submission_key = action["submission_key"]
        version = store.get_artifact_version(version_id)
        if version is None:
            rejected.append({"submission_key": submission_key, "logical_key": logical_key, "reason": "artifact version not found"})
            store.emit_event("artifact.submission_rejected", data={"submission_key": submission_key, "logical_key": logical_key, "artifact_version_id": version_id, "reason": "artifact_version_not_found"})
            continue
        if version["logical_key"] != logical_key:
            rejected.append({"submission_key": submission_key, "logical_key": logical_key, "reason": "logical key mismatch"})
            store.emit_event("artifact.submission_rejected", data={"submission_key": submission_key, "logical_key": logical_key, "artifact_version_id": version_id, "reason": "logical_key_mismatch"})
            continue
        try:
            policy = app.policy_for(version)
        except Exception as exc:
            rejected.append({"submission_key": submission_key, "logical_key": logical_key, "reason": f"policy error: {exc}"})
            continue
        if policy is None:
            rejected.append({"submission_key": submission_key, "logical_key": logical_key, "reason": "application returned no quality policy"})
            store.emit_event("artifact.submission_rejected", data={"submission_key": submission_key, "logical_key": logical_key, "artifact_version_id": version_id, "reason": "no_policy"})
            continue
        try:
            sub = store.try_submit(submission_key=submission_key, logical_key=logical_key, artifact_version_id=version_id, policy=policy)
            submitted.append(sub)
        except Exception as exc:
            reason = getattr(exc, "code", type(exc).__name__) + ": " + str(exc)
            rejected.append({"submission_key": submission_key, "logical_key": logical_key, "reason": reason})
            if getattr(exc, "code", "") in ("QUALITY_GATE_FAILED", "ARTIFACT_NOT_CURRENT"):
                store.emit_event("artifact.submission_rejected", data={"submission_key": submission_key, "logical_key": logical_key, "artifact_version_id": version_id, "reason": reason[:500]})
    return {"plan": plan_result, "submitted": submitted, "rejected": rejected}
