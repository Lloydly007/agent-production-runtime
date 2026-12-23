"""Accelerated multi-role production simulation used by tests and benchmark evidence.

This is a deterministic mock workload (not a model benchmark). It exercises DAG
unlocking, fan-out, role limits, transient/rate-limit retries, independent quality
gates and idempotent submission over many short tasks.
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any

from tests.support import REPO_ROOT, make_config
from apr.application import Application
from apr.model import GateRequirement, QualityPolicy, Usage, ValidationOutcome
from apr.runtime import Runtime

POLICY = QualityPolicy(
    "sim-policy",
    "v1",
    (
        GateRequirement("checked", "sim-check/v1", "pass", True),
        GateRequirement("independent_review", "sim-review/v1", "pass", True),
    ),
)


class SimulationApp(Application):
    name = "simulation-workload"
    config_version = "sim-v1"

    def __init__(self, config=None):
        super().__init__(config)
        self.items = int(self.config.get("items", 40))
        self.seed = int(self.config.get("seed", 7))
        self._counts: dict[str, int] = {}
        self._lock = threading.Lock()

    def policy_for(self, artifact: dict[str, Any]) -> QualityPolicy | None:
        if artifact.get("kind") == "sim_item":
            return POLICY
        return None

    def _usage(self, inp: int = 30, out: int = 20) -> Usage:
        return Usage.estimated(input_tokens=inp, output_tokens=out, model_calls=0, agent_starts=1)

    def plan(self, ctx) -> None:
        for i in range(self.items):
            lk = f"sim:item:{i:03d}"
            gkey = f"sim:gen:{i:03d}"
            gtask = ctx.get_task(gkey)
            if gtask is None:
                ctx.propose_task(
                    dedup_key=gkey, task_type="generate", role="generator", backend="mock",
                    priority=60, input={"item": i, "seed": self.seed}, max_attempts=3, timeout_ms=20_000,
                )
                continue
            if gtask["status"] != "succeeded":
                continue
            head = ctx.head(lk)
            if head is None:
                continue
            version = ctx.version(head["artifact_version_id"])
            if version is None:
                continue
            vid = version["id"]
            producer = ctx.get_task_by_id(version["task_id"])
            producer_key = producer["dedup_key"] if producer else gkey
            checked = ctx.reviews(vid, "checked")
            if not checked:
                ckey = f"sim:check:{i:03d}:v{version['version']}"
                if ctx.get_task(ckey) is None:
                    ctx.propose_task(
                        dedup_key=ckey, task_type="check", role="checker", backend="mock",
                        priority=70, depends_on=[producer_key],
                        input_artifacts=[{"name": "draft", "version_id": vid, "digest": version["digest"]}],
                        input={"item": i}, max_attempts=3, timeout_ms=20_000,
                    )
                continue
            latest_check = ctx.latest_review(vid, "checked")
            if not latest_check or latest_check["verdict"] != "pass":
                continue
            reviewed = ctx.reviews(vid, "independent_review")
            ckey = f"sim:check:{i:03d}:v{version['version']}"
            if not reviewed:
                rkey = f"sim:review:{i:03d}:v{version['version']}"
                if ctx.get_task(rkey) is None:
                    ctx.propose_task(
                        dedup_key=rkey, task_type="review", role="reviewer", backend="mock",
                        priority=75, depends_on=[ckey],
                        input_artifacts=[{"name": "draft", "version_id": vid, "digest": version["digest"]}],
                        input={"item": i}, max_attempts=3, timeout_ms=20_000,
                    )
                continue
            latest_review = ctx.latest_review(vid, "independent_review")
            if latest_review and latest_review["verdict"] == "pass" and ctx.submission_for_version(vid) is None:
                ctx.request_submission(lk, vid, f"submit:sim:{i:03d}:v{version['version']}")

    def execute(self, ctx) -> None:
        i = int(ctx.input["item"])
        if ctx.task_type == "generate":
            with self._lock:
                n = self._counts.get(ctx.task_id, 0) + 1
                self._counts[ctx.task_id] = n
            # Deterministic short delays 4..24 ms.
            ctx.sleep((4 + ((i * 7) % 11) * 2) / 1000.0)
            if n == 1 and i % 7 == 0:
                ctx.set_usage(self._usage(8, 4))
                ctx.fail("SIM_TRANSIENT", "injected transient failure", error_class="transient", retryable=None)
            if n == 1 and i % 11 == 0:
                ctx.set_usage(self._usage(8, 4))
                ctx.fail("SIM_RATE_LIMIT", "injected rate-limit response", error_class="rate_limited", retryable=None)
            item = {"item": i, "value": i * i + self.seed, "source": "synthetic-simulation"}
            ctx.write_artifact(f"sim:item:{i:03d}", item, kind="sim_item", schema_version="sim-item/v1")
            ctx.set_result({"item": i})
            ctx.set_usage(self._usage(40, 30))
            return
        if ctx.task_type == "check":
            draft = ctx.read_input_json("draft")
            item = int(ctx.input["item"])
            findings: list[str] = []
            if draft.get("value") != item * item + self.seed:
                findings.append("value formula mismatch")
            if not draft.get("source"):
                findings.append("missing source marker")
            verdict = "pass" if not findings else "fail"
            ctx.add_review("draft", gate="checked", verdict=verdict, criteria_version="sim-check/v1", findings=findings)
            ctx.set_result({"item": item, "verdict": verdict})
            ctx.set_usage(self._usage(15, 10))
            return
        if ctx.task_type == "review":
            draft = ctx.read_input_json("draft")
            item = int(ctx.input["item"])
            findings: list[str] = []
            if draft.get("item") != item or not isinstance(draft.get("value"), int):
                findings.append("draft shape/identity mismatch")
            verdict = "pass" if not findings else "revise"
            ctx.add_review("draft", gate="independent_review", verdict=verdict, criteria_version="sim-review/v1", findings=findings)
            ctx.set_result({"item": item, "verdict": verdict})
            ctx.set_usage(self._usage(20, 8))
            return
        ctx.fail("UNKNOWN_TASK_TYPE", ctx.task_type, error_class="permanent")

    def validate(self, ctx, task, result, staged) -> ValidationOutcome:
        tt = task["task_type"]
        if tt == "generate":
            if len(staged) != 1 or staged[0]["kind"] != "sim_item" or staged[0]["schema_version"] != "sim-item/v1":
                return ValidationOutcome.rejected("invalid simulation item artifact")
            payload = ctx.staged_json(staged[0])
            if not isinstance(payload.get("value"), int) or payload.get("item") != task["input"].get("item"):
                return ValidationOutcome.rejected("simulation item payload invalid")
            return ValidationOutcome.passed()
        if tt in ("check", "review"):
            gate = "checked" if tt == "check" else "independent_review"
            criteria = "sim-check/v1" if tt == "check" else "sim-review/v1"
            if len(result.reviews) != 1 or result.reviews[0].gate != gate or result.reviews[0].criteria_version != criteria:
                return ValidationOutcome.rejected("simulation review contract mismatch")
            if result.reviews[0].verdict != result.result.get("verdict"):
                return ValidationOutcome.rejected("simulation review verdict mismatch")
            return ValidationOutcome.passed()
        return ValidationOutcome.rejected("unexpected task type")


def create_app(config=None):
    return SimulationApp(config)


def run_simulation(base_dir: str | Path, *, items: int = 40, seed: int = 7):
    cfg = make_config(
        base_dir,
        application="tests.simulation_app:create_app",
        app_config={"items": items, "seed": seed},
        backends={"mock": {"type": "mock"}},
        default_backend="mock",
        python_paths=[str(REPO_ROOT)],
        scheduler={
            "max_running": 8, "lease_ms": 5000, "heartbeat_interval_ms": 400, "poll_interval_ms": 10,
            "role_limits": {"generator": 4, "checker": 3, "reviewer": 3}, "aging_per_second": 0.0,
            "max_pending": 500,
            "retry": {"base_delay_ms": 10, "factor": 2.0, "max_delay_ms": 40, "jitter_fraction": 0.0},
        },
        runtime={"exit_when_idle": True, "idle_grace_ms": 200, "metrics_interval_ms": 20, "db_busy_retry_ms": 1000, "min_free_disk_mb": 10, "cancel_grace_ms": 500, "work_retention_hours": 24},
        supervisor={"host_epoch_seconds": 60.0, "drain_grace_seconds": 5.0, "max_host_rss_mb": 512.0, "min_free_disk_mb": 20.0, "failure_threshold": 2, "restart_backoff_ms": 100, "max_restart_backoff_ms": 1000, "heartbeat_stale_seconds": 10.0},
    )
    rt = Runtime(cfg)
    started = time.monotonic()
    summary = rt.run(max_seconds=60)
    summary["client_elapsed_ms"] = int((time.monotonic() - started) * 1000)
    return cfg, rt, summary
