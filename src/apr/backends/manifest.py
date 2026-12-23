"""Strict parser for worker result manifests and common backend helpers."""
from __future__ import annotations

import hmac
import json
from pathlib import Path
from typing import Any

from ..errors import ValidationError
from ..model import ArtifactSpec, RawExecutionResult, ReviewProposal, Usage
from ..util import sha256_text

MAX_MANIFEST_BYTES = 4 * 1024 * 1024


def failure_result(code: str, message: str, *, error_class: str = "backend", retryable: bool | None = None, diagnostics: dict[str, Any] | None = None, usage: Usage | None = None) -> RawExecutionResult:
    return RawExecutionResult(
        ok=False,
        error_code=code,
        error_message=(message or code)[:2000],
        error_class=error_class,
        retryable=retryable,
        diagnostics=diagnostics or {},
        usage=usage or Usage.unavailable(),
    )


def parse_manifest(
    data: Any,
    *,
    task_id: str,
    attempt_id: str,
    expected_nonce: str | None = None,
    expected_nonce_hash: str | None = None,
) -> RawExecutionResult:
    """Validate a worker manifest, including echo of the per-attempt secret nonce."""
    if not isinstance(data, dict):
        raise ValidationError("INVALID_MANIFEST", "manifest must be a JSON object")
    if data.get("protocol_version") != 1:
        raise ValidationError("INVALID_MANIFEST", f"unsupported manifest protocol_version: {data.get('protocol_version')!r}")
    if data.get("task_id") != task_id or data.get("attempt_id") != attempt_id:
        raise ValidationError("MANIFEST_IDENTITY_MISMATCH", "manifest task_id/attempt_id does not match the leased attempt")
    nonce = data.get("nonce")
    if not isinstance(nonce, str):
        raise ValidationError("MANIFEST_NONCE_MISMATCH", "manifest nonce is missing")
    if expected_nonce is not None:
        if not hmac.compare_digest(nonce, expected_nonce):
            raise ValidationError("MANIFEST_NONCE_MISMATCH", "manifest nonce does not match the attempt result_nonce")
    elif expected_nonce_hash is not None:
        if not hmac.compare_digest(sha256_text(nonce), expected_nonce_hash):
            raise ValidationError("MANIFEST_NONCE_MISMATCH", "manifest nonce hash does not match the attempt")
    else:
        raise ValidationError("MANIFEST_NONCE_UNCHECKED", "no expected nonce or nonce hash supplied")
    ok = data.get("ok")
    if not isinstance(ok, bool):
        raise ValidationError("INVALID_MANIFEST", "manifest ok must be boolean")
    usage = Usage.from_dict(data.get("usage") if isinstance(data.get("usage"), dict) else None)
    finished = data.get("finished_at_ms")
    finished_at = int(finished) if isinstance(finished, (int, float)) and not isinstance(finished, bool) else None
    diagnostics = data.get("diagnostics") if isinstance(data.get("diagnostics"), dict) else {}
    if not ok:
        err = data.get("error") if isinstance(data.get("error"), dict) else {}
        code = str(err.get("code") or "WORKER_FAILED")
        message = str(err.get("message") or code)
        error_class = str(err.get("class") or "permanent")
        retryable = err.get("retryable")
        if not isinstance(retryable, bool):
            retryable = None
        return RawExecutionResult(
            ok=False,
            usage=usage,
            error_code=code,
            error_message=message[:2000],
            error_class=error_class,
            retryable=retryable,
            diagnostics=diagnostics,
            worker_finished_at_ms=finished_at,
        )
    result = data.get("result")
    if not isinstance(result, dict):
        raise ValidationError("INVALID_MANIFEST", "successful manifest result must be a JSON object")
    raw_artifacts = data.get("artifacts") or []
    if not isinstance(raw_artifacts, list):
        raise ValidationError("INVALID_MANIFEST", "artifacts must be a list")
    artifacts = [ArtifactSpec.from_dict(a) for a in raw_artifacts]
    raw_reviews = data.get("reviews") or []
    if not isinstance(raw_reviews, list):
        raise ValidationError("INVALID_MANIFEST", "reviews must be a list")
    reviews = [ReviewProposal.from_dict(r) for r in raw_reviews]
    session_id = data.get("session_id") if isinstance(data.get("session_id"), str) else None
    return RawExecutionResult(
        ok=True,
        result=result,
        artifacts=artifacts,
        reviews=reviews,
        usage=usage,
        diagnostics=diagnostics,
        worker_finished_at_ms=finished_at,
        session_id=session_id,
    )


def load_manifest_file(
    workspace: Path,
    *,
    task_id: str,
    attempt_id: str,
    expected_nonce: str | None = None,
    expected_nonce_hash: str | None = None,
) -> RawExecutionResult:
    path = workspace / "result.json"
    if not path.is_file():
        raise ValidationError("MANIFEST_MISSING", "worker did not write result.json in the attempt workspace")
    if path.stat().st_size > MAX_MANIFEST_BYTES:
        raise ValidationError("MANIFEST_TOO_LARGE", "result.json exceeds the protocol size limit")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ValidationError("INVALID_MANIFEST_JSON", f"cannot parse result.json: {exc}") from exc
    return parse_manifest(data, task_id=task_id, attempt_id=attempt_id, expected_nonce=expected_nonce, expected_nonce_hash=expected_nonce_hash)
