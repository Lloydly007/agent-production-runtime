"""Application adapter contract.

Applications define deterministic planning, task handlers, validators, quality
policies and optional prompt/backend maintenance hooks.  The runtime core never
imports domain-specific vocabulary, repository or research rules.
"""
from __future__ import annotations

import json
from typing import Any

from .model import QualityPolicy, RawExecutionResult, ValidationOutcome


class Application:
    name: str = "application"
    config_version: str = "1"

    def __init__(self, config: dict[str, Any] | None = None):
        self.config: dict[str, Any] = dict(config or {})

    # ---- deterministic control-plane hooks ---------------------------------
    def plan(self, ctx) -> None:
        """Propose idempotent tasks / submissions from durable state via ``ctx``."""

    def policy_for(self, artifact: dict[str, Any]) -> QualityPolicy | None:
        """Return the quality gate policy that must be satisfied to submit a version."""
        return None

    # ---- worker / semantic execution hooks ---------------------------------
    def execute(self, ctx) -> None:
        """Execute one task inside a HandlerContext (host or isolated process)."""
        raise NotImplementedError(f"application {self.name!r} does not implement execute()")

    def validate(self, ctx, task: dict[str, Any], result: RawExecutionResult, staged: list) -> ValidationOutcome:
        """Programmatic pre-commit validation. Runs before any result state is committed."""
        return ValidationOutcome.passed()

    def build_prompt(self, request: dict[str, Any], inputs: list[dict[str, Any]], workspace: str) -> str:
        """Default instruction envelope for CLI agents such as DSH headless."""
        task_hint = request.get("input", {}).get("instructions")
        lines = [
            "You are executing one bounded APR task in an isolated workspace.",
            f"Task id: {request['task_id']}",
            f"Attempt id: {request['attempt_id']}",
            f"Task type: {request['task_type']}",
            f"Role: {request['role']}",
            f"Workspace: {workspace}",
            "",
            "Read request.json in the workspace for the full task input and input artifact paths.",
            "Do not modify files under inputs/. Do not read unrelated host files or credentials.",
        ]
        if task_hint:
            lines += ["", "Task instructions:", str(task_hint)]
        lines += [
            "",
            "When finished you MUST write result.json in the workspace root with this envelope:",
            json.dumps(
                {
                    "protocol_version": 1,
                    "task_id": request["task_id"],
                    "attempt_id": request["attempt_id"],
                    "nonce": request["result_nonce"],
                    "ok": True,
                    "result": {"your_structured_result": "..."},
                    "usage": {"source": "unavailable"},
                    "artifacts": [
                        {
                            "logical_key": "example:output",
                            "kind": "document",
                            "schema_version": "example/v1",
                            "media_type": "application/json",
                            "path": "artifacts/output.json",
                            "base_version_id": None,
                        }
                    ],
                    "reviews": [],
                },
                ensure_ascii=False,
                indent=2,
            ),
            "The nonce must be echoed exactly. On failure, set ok=false and error={code,message,class,retryable}.",
            "Only files declared in artifacts are ingested into the content-addressed store; paths must stay inside the workspace.",
        ]
        return "\n".join(lines)

    # ---- lifecycle maintenance hook (called only while no host is running) --
    def maintenance(self, ctx) -> None:
        """Optional application-owned cleanup between bounded runtime epochs."""

