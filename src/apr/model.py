"""Shared protocol dataclasses for tasks, artifacts, reviews, usage and execution."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from .errors import ValidationError


USAGE_SOURCES = ("reported", "estimated", "unavailable")
REVIEW_VERDICTS = ("pass", "revise", "fail")
ERROR_CLASSES = (
    "transient",
    "rate_limited",
    "timeout",
    "resource",
    "backend",
    "contract",
    "conflict",
    "permanent",
    "cancelled",
    "dependency",
    "policy",
)


@dataclass
class TaskProposal:
    dedup_key: str
    task_type: str
    role: str
    backend: str
    input: dict[str, Any] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)
    input_artifacts: list[dict[str, Any]] = field(default_factory=list)
    priority: float = 50.0
    max_attempts: int = 3
    timeout_ms: int = 60_000
    budget_key: str | None = None
    estimated_tokens: int = 0
    is_rework: bool = False


@dataclass
class TaskView:
    id: str
    workflow_id: str
    dedup_key: str
    task_type: str
    role: str
    backend: str
    status: str
    attempts: int
    max_attempts: int
    priority: float
    input: dict[str, Any]
    input_hash: str
    created_at_ms: int
    updated_at_ms: int
    completed_at_ms: int | None
    not_before_ms: int
    is_rework: bool
    error_code: str | None = None
    error_class: str | None = None
    error_message: str | None = None


@dataclass
class Usage:
    source: Literal["reported", "estimated", "unavailable"] = "unavailable"
    input_tokens: int | None = None
    output_tokens: int | None = None
    cache_read_tokens: int | None = None
    model_calls: int | None = None
    agent_starts: int | None = None
    cost_usd: float | None = None
    pricing_configured: bool = False

    def __post_init__(self) -> None:
        if self.source not in USAGE_SOURCES:
            raise ValidationError("INVALID_USAGE", f"unknown usage source: {self.source!r}")
        if self.source == "unavailable":
            return
        for name in ("input_tokens", "output_tokens", "cache_read_tokens", "model_calls", "agent_starts"):
            if getattr(self, name) is None:
                setattr(self, name, 0)
            val = getattr(self, name)
            if not isinstance(val, int) or val < 0:
                raise ValidationError("INVALID_USAGE", f"{name} must be a non-negative integer")
        if self.cost_usd is not None and (not isinstance(self.cost_usd, (int, float)) or self.cost_usd < 0):
            raise ValidationError("INVALID_USAGE", "cost_usd must be non-negative or null")

    @classmethod
    def unavailable(cls) -> "Usage":
        return cls(source="unavailable")

    @classmethod
    def reported(
        cls,
        *,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        model_calls: int = 1,
        agent_starts: int = 1,
        cost_usd: float | None = None,
        pricing_configured: bool = False,
    ) -> "Usage":
        return cls("reported", input_tokens, output_tokens, cache_read_tokens, model_calls, agent_starts, cost_usd, pricing_configured)

    @classmethod
    def estimated(
        cls,
        *,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        model_calls: int = 0,
        agent_starts: int = 1,
    ) -> "Usage":
        return cls("estimated", input_tokens, output_tokens, cache_read_tokens, model_calls, agent_starts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "model_calls": self.model_calls,
            "agent_starts": self.agent_starts,
            "cost_usd": self.cost_usd,
            "pricing_configured": self.pricing_configured,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "Usage":
        if not data:
            return cls.unavailable()
        allowed = {k: data.get(k) for k in ("source", "input_tokens", "output_tokens", "cache_read_tokens", "model_calls", "agent_starts", "cost_usd", "pricing_configured") if k in data}
        allowed.setdefault("source", "unavailable")
        return cls(**allowed)


@dataclass
class ArtifactSpec:
    """An artifact declaration emitted by a worker. ``path`` is workspace-relative."""

    logical_key: str
    kind: str
    schema_version: str
    path: str
    media_type: str = "application/octet-stream"
    base_version_id: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    declared_sha256: str | None = None

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "ArtifactSpec":
        if not isinstance(d, dict):
            raise ValidationError("INVALID_MANIFEST", "artifact declaration must be an object")
        for key in ("logical_key", "kind", "schema_version", "path"):
            if not isinstance(d.get(key), str) or not d[key].strip():
                raise ValidationError("INVALID_MANIFEST", f"artifact.{key} must be a non-empty string")
        return cls(
            logical_key=d["logical_key"],
            kind=d["kind"],
            schema_version=d["schema_version"],
            path=d["path"],
            media_type=str(d.get("media_type") or "application/octet-stream"),
            base_version_id=d.get("base_version_id") or None,
            metadata=d.get("metadata") if isinstance(d.get("metadata"), dict) else {},
            declared_sha256=d.get("declared_sha256") or None,
        )


@dataclass
class StagedArtifact:
    logical_key: str
    kind: str
    schema_version: str
    media_type: str
    base_version_id: str | None
    metadata: dict[str, Any]
    digest: str
    size_bytes: int
    source_path: str = ""


@dataclass
class ReviewProposal:
    gate: str
    artifact_version_id: str
    artifact_digest: str
    verdict: str
    criteria_version: str
    findings: list[Any] = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "ReviewProposal":
        if not isinstance(d, dict):
            raise ValidationError("INVALID_MANIFEST", "review declaration must be an object")
        gate = d.get("gate")
        version_id = d.get("artifact_version_id") or d.get("target_version_id")
        digest = d.get("artifact_digest") or d.get("target_digest")
        verdict = d.get("verdict")
        criteria = d.get("criteria_version")
        if not all(isinstance(x, str) and x.strip() for x in (gate, version_id, digest, verdict, criteria)):
            raise ValidationError("INVALID_MANIFEST", "review requires gate, target version/digest, verdict and criteria_version")
        if verdict not in REVIEW_VERDICTS:
            raise ValidationError("INVALID_MANIFEST", f"invalid review verdict: {verdict!r}")
        findings = d.get("findings", [])
        if not isinstance(findings, list):
            raise ValidationError("INVALID_MANIFEST", "review.findings must be a list")
        if not isinstance(digest, str) or len(digest) != 64:
            raise ValidationError("INVALID_MANIFEST", "review target digest must be a sha256 hex digest")
        return cls(gate=gate.strip(), artifact_version_id=version_id, artifact_digest=digest, verdict=verdict, criteria_version=criteria.strip(), findings=findings)


@dataclass
class RawExecutionResult:
    ok: bool = True
    result: dict[str, Any] = field(default_factory=dict)
    artifacts: list[ArtifactSpec] = field(default_factory=list)
    reviews: list[ReviewProposal] = field(default_factory=list)
    usage: Usage = field(default_factory=Usage.unavailable)
    error_code: str | None = None
    error_message: str | None = None
    error_class: str = "permanent"
    retryable: bool | None = None
    diagnostics: dict[str, Any] = field(default_factory=dict)
    worker_finished_at_ms: int | None = None
    session_id: str | None = None


@dataclass
class ValidationOutcome:
    ok: bool
    code: str = "VALIDATION_FAILED"
    message: str = ""
    error_class: str = "contract"
    retryable: bool = False
    details: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def passed(cls) -> "ValidationOutcome":
        return cls(ok=True)

    @classmethod
    def rejected(cls, message: str, *, code: str = "VALIDATION_FAILED", error_class: str = "contract", retryable: bool = False, details: dict[str, Any] | None = None) -> "ValidationOutcome":
        return cls(False, code, message, error_class, retryable, details or {})


@dataclass(frozen=True)
class GateRequirement:
    name: str
    criteria_version: str
    required_verdict: str = "pass"
    require_independent_role: bool = True


@dataclass(frozen=True)
class QualityPolicy:
    name: str
    version: str
    gates: tuple[GateRequirement, ...]


@dataclass
class ArtifactInput:
    name: str
    logical_key: str
    artifact_version_id: str
    digest: str
    kind: str
    schema_version: str
    media_type: str
    metadata: dict[str, Any] = field(default_factory=dict)
    path: str = ""
    size_bytes: int = 0

    def to_dict(self, include_content: bool = False, content: Any = None) -> dict[str, Any]:
        d = {
            "name": self.name,
            "logical_key": self.logical_key,
            "artifact_version_id": self.artifact_version_id,
            "digest": self.digest,
            "kind": self.kind,
            "schema_version": self.schema_version,
            "media_type": self.media_type,
            "metadata": self.metadata,
            "path": self.path,
            "size_bytes": self.size_bytes,
        }
        if include_content:
            d["content"] = content
        return d

