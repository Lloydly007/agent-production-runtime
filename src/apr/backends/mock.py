"""In-process deterministic backend for unit tests and offline repetitions."""
from __future__ import annotations

import time

from ..context import HandlerContext
from ..errors import ExecutionCancelled, WorkerFailure
from ..model import RawExecutionResult, Usage
from ..util import atomic_write_json
from .base import Backend, BackendCapabilities, ExecutionRequest, RunControl
from .manifest import failure_result, parse_manifest


class MockBackend(Backend):
    type = "mock"

    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(fresh_process=False, reports_usage="permitted", cancellable=True, structured_output="in_process", maintenance_hook=False)

    def execute(self, request: ExecutionRequest, app, control: RunControl) -> RawExecutionResult:
        ctx = HandlerContext(request.as_dict(), request.workspace, application_config=request.application_config, control=control)
        try:
            if control.cancel_event.is_set():
                raise ExecutionCancelled(control.reason or "cancelled")
            app.execute(ctx)
            if control.cancel_event.is_set():
                raise ExecutionCancelled(control.reason or "cancelled")
            manifest = ctx.manifest(ok=True)
        except WorkerFailure as exc:
            manifest = ctx.manifest(
                ok=False,
                error={"code": exc.code, "message": exc.message, "class": exc.error_class, "retryable": exc.retryable},
            )
        except ExecutionCancelled as exc:
            manifest = ctx.manifest(ok=False, error={"code": "WORKER_CANCELLED", "message": str(exc), "class": "cancelled", "retryable": True})
        except Exception as exc:
            manifest = ctx.manifest(
                ok=False,
                error={"code": "HANDLER_EXCEPTION", "message": f"{type(exc).__name__}: {exc}", "class": "backend", "retryable": True},
            )
        # Persist the manifest as a durable outbox record, mirroring process/CLI workers.
        # If the host dies before ingestion, lease recovery can adopt these exact bytes.
        atomic_write_json(request.workspace / "result.json", manifest, indent=None)
        return parse_manifest(manifest, task_id=request.task_id, attempt_id=request.attempt_id, expected_nonce=request.result_nonce)
