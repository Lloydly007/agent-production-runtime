"""Example A: small knowledge-base item workflow.

generate -> programmatic schema validation -> independent review -> targeted
revision when needed -> fresh independent review -> quality-gated submission.
All data is synthetic and independent of NETEM.
"""
from __future__ import annotations

import json
from typing import Any

from apr.application import Application
from apr.model import GateRequirement, QualityPolicy, Usage, ValidationOutcome

CONCEPTS: dict[str, dict[str, Any]] = {
    "photosynthesis": {
        "id": "photosynthesis",
        "question": "Which statement best describes photosynthesis?",
        "options": [
            "Plants convert light energy into chemical energy stored in glucose.",
            "Plants absorb oxygen to make glucose directly from soil.",
            "Animals convert sunlight into protein inside mitochondria.",
            "Plants release carbon dioxide as the main product of the light reactions.",
        ],
        "answer_index": 0,
        "explanation": "Photosynthesis converts light energy into chemical energy stored in glucose.",
        "domain": "biology",
    },
    "mitosis": {
        "id": "mitosis",
        "question": "What is the main outcome of mitosis?",
        "options": [
            "Two genetically identical daughter cells are produced.",
            "Four genetically unique gametes are produced.",
            "A cell doubles its chromosome number permanently.",
            "Proteins are degraded into amino acids.",
        ],
        "answer_index": 0,
        "explanation": "Mitosis produces two genetically identical daughter cells from one parent cell.",
        "domain": "biology",
    },
    "osmosis": {
        "id": "osmosis",
        "question": "What best describes osmosis across a selectively permeable membrane?",
        "options": [
            "Water moves from higher water potential to lower water potential.",
            "Solutes move from lower concentration to higher concentration using ATP.",
            "Water moves only from lower to higher water potential.",
            "Large proteins diffuse freely across the lipid bilayer.",
        ],
        "answer_index": 0,
        "explanation": "Osmosis is the net diffusion of water across a selectively permeable membrane toward lower water potential.",
        "domain": "biology",
    },
    "respiration": {
        "id": "respiration",
        "question": "Where does glycolysis take place in a eukaryotic cell?",
        "options": [
            "In the cytosol",
            "In the mitochondrial matrix",
            "On the outer mitochondrial membrane",
            "Inside the nucleus",
        ],
        "answer_index": 0,
        "explanation": "Glycolysis occurs in the cytosol and does not require oxygen directly.",
        "domain": "biology",
    },
}

REVIEW_CRITERIA = "kb-review/v1"
POLICY = QualityPolicy(
    "kb-item-policy",
    "v1",
    (GateRequirement("independent_review", REVIEW_CRITERIA, "pass", True),),
)


class KnowledgeBaseApp(Application):
    name = "knowledge-base-demo"
    config_version = "kb-app/v1"

    def __init__(self, config=None):
        super().__init__(config)
        ids = self.config.get("concept_ids") or list(CONCEPTS)
        self.concepts = {cid: CONCEPTS[cid] for cid in ids if cid in CONCEPTS}
        if not self.concepts:
            raise ValueError("no valid concept_ids configured")

    @staticmethod
    def logical_key(item_id: str) -> str:
        return f"kb-item:{item_id}"

    def policy_for(self, artifact: dict[str, Any]) -> QualityPolicy | None:
        if artifact.get("kind") == "knowledge_item":
            return POLICY
        return None

    # ---------------------------------------------------------------- planning
    def plan(self, ctx) -> None:
        backend = self.config.get("_unused", "mock")
        for item_id, concept in self.concepts.items():
            logical_key = self.logical_key(item_id)
            gen_key = f"kb:{item_id}:generate"
            gen_task = ctx.get_task(gen_key)
            if gen_task is None:
                ctx.propose_task(
                    dedup_key=gen_key,
                    task_type="generate_item",
                    role="generator",
                    backend=self.config.get("generator_backend", "mock"),
                    priority=60,
                    input={"item_id": item_id, "concept": concept},
                    max_attempts=2,
                    timeout_ms=30_000,
                )
                continue
            head = ctx.head(logical_key)
            if head is None:
                continue
            version = ctx.version(head["artifact_version_id"])
            if version is None:
                continue
            producer = ctx.get_task_by_id(version["task_id"])
            producer_key = producer["dedup_key"] if producer else gen_key
            reviews = ctx.reviews(version["id"], "independent_review")
            if not reviews:
                audit_key = f"kb:{item_id}:audit:v{version['version']}"
                if ctx.get_task(audit_key) is None:
                    ctx.propose_task(
                        dedup_key=audit_key,
                        task_type="review_item",
                        role="reviewer",
                        backend=self.config.get("reviewer_backend", "mock"),
                        priority=70,
                        depends_on=[producer_key],
                        input_artifacts=[{"name": "draft", "version_id": version["id"], "digest": version["digest"]}],
                        input={"item_id": item_id, "target_version": version["version"]},
                        max_attempts=2,
                        timeout_ms=30_000,
                    )
                continue
            latest = ctx.latest_review(version["id"], "independent_review")
            if latest and latest["verdict"] == "pass":
                if ctx.submission_for_version(version["id"]) is None:
                    ctx.request_submission(logical_key, version["id"], f"submit:kb:{item_id}:v{version['version']}")
                continue
            if latest and latest["verdict"] in ("revise", "fail"):
                audit_key = f"kb:{item_id}:audit:v{version['version']}"
                revise_key = f"kb:{item_id}:revise:from-v{version['version']}"
                if ctx.get_task(revise_key) is None:
                    ctx.propose_task(
                        dedup_key=revise_key,
                        task_type="revise_item",
                        role="generator",
                        backend=self.config.get("generator_backend", "mock"),
                        priority=80,
                        depends_on=[audit_key],
                        input_artifacts=[{"name": "draft", "version_id": version["id"], "digest": version["digest"]}],
                        input={"item_id": item_id, "expected_base_version_id": version["id"], "findings": latest["findings"]},
                        max_attempts=2,
                        timeout_ms=30_000,
                        is_rework=True,
                    )

    # ---------------------------------------------------------------- execution
    def _estimate(self, input_tokens: int, output_tokens: int) -> Usage:
        return Usage.estimated(input_tokens=input_tokens, output_tokens=output_tokens, model_calls=0, agent_starts=1)

    def _build_item(self, concept: dict[str, Any], *, correct: bool) -> dict[str, Any]:
        options = list(concept["options"])
        index = int(concept["answer_index"])
        if not correct:
            index = (index + 1) % len(options)
        return {
            "item_id": concept["id"],
            "domain": concept["domain"],
            "question": concept["question"],
            "options": options,
            "correct_index": index,
            "explanation": concept["explanation"],
        }

    def execute(self, ctx) -> None:
        item_id = str(ctx.input["item_id"])
        concept = self.concepts[item_id]
        logical_key = self.logical_key(item_id)
        if ctx.task_type == "generate_item":
            # The synthetic initial draft for osmosis is deliberately flawed so the
            # independent review and targeted revision branches are exercised.
            flawed = item_id == "osmosis"
            item = self._build_item(concept, correct=not flawed)
            ctx.write_artifact(logical_key, item, kind="knowledge_item", schema_version="kb-item/v1")
            ctx.set_result({"item_id": item_id, "draft": "initial", "flawed_for_demo": flawed})
            ctx.set_usage(self._estimate(120, 80))
            return
        if ctx.task_type == "revise_item":
            draft = ctx.read_input_json("draft")
            findings = ctx.input.get("findings") or []
            revised = dict(draft)
            # Apply the targeted correction requested by the reviewer: align the
            # selected option with the rubric and regenerate the explanation.
            revised["correct_index"] = int(concept["answer_index"])
            revised["explanation"] = concept["explanation"]
            base_id = ctx.inputs[0]["artifact_version_id"]
            ctx.write_artifact(
                logical_key,
                revised,
                kind="knowledge_item",
                schema_version="kb-item/v1",
                base_version_id=base_id,
                metadata={"revision_of": base_id},
            )
            ctx.set_result({"item_id": item_id, "revision": True, "addressed_findings": len(findings)})
            ctx.set_usage(self._estimate(150, 60))
            return
        if ctx.task_type == "review_item":
            draft = ctx.read_input_json("draft")
            findings: list[str] = []
            expected = int(concept["answer_index"])
            if not isinstance(draft.get("correct_index"), int) or draft["correct_index"] != expected:
                findings.append(
                    f"correct_index={draft.get('correct_index')} does not match the expected option index {expected} for {item_id}"
                )
            if not str(draft.get("explanation") or "").strip():
                findings.append("explanation is empty")
            if len({str(o) for o in draft.get("options") or []}) != 4:
                findings.append("expected four distinct options")
            verdict = "pass" if not findings else "revise"
            ctx.add_review("draft", gate="independent_review", verdict=verdict, criteria_version=REVIEW_CRITERIA, findings=findings)
            ctx.set_result({"item_id": item_id, "verdict": verdict, "findings": findings})
            ctx.set_usage(self._estimate(100, 40))
            return
        ctx.fail("UNKNOWN_TASK_TYPE", f"unsupported task type {ctx.task_type}", error_class="permanent")

    # ---------------------------------------------------------------- validation
    def validate(self, ctx, task, result, staged) -> ValidationOutcome:
        if task["task_type"] == "review_item":
            if len(result.reviews) != 1:
                return ValidationOutcome.rejected("review task must emit exactly one review")
            rv = result.reviews[0]
            if rv.gate != "independent_review" or rv.criteria_version != REVIEW_CRITERIA:
                return ValidationOutcome.rejected("review gate or criteria version mismatch")
            if rv.verdict != result.result.get("verdict"):
                return ValidationOutcome.rejected("review verdict disagrees with structured result")
            return ValidationOutcome.passed()
        if len(staged) != 1:
            return ValidationOutcome.rejected("item task must produce exactly one artifact")
        item = staged[0]
        if item["kind"] != "knowledge_item" or item["schema_version"] != "kb-item/v1":
            return ValidationOutcome.rejected("artifact kind/schema mismatch")
        try:
            payload = ctx.staged_json(item)
        except Exception as exc:
            return ValidationOutcome.rejected(f"item is not valid JSON: {exc}")
        if not isinstance(payload, dict):
            return ValidationOutcome.rejected("item must be a JSON object")
        options = payload.get("options")
        if not isinstance(payload.get("question"), str) or not payload["question"].strip().endswith("?"):
            return ValidationOutcome.rejected("question must be a non-empty interrogative sentence")
        if not isinstance(options, list) or len(options) != 4 or any(not isinstance(o, str) or not o.strip() for o in options):
            return ValidationOutcome.rejected("item requires exactly four non-empty string options")
        if len(set(options)) != 4:
            return ValidationOutcome.rejected("options must be distinct")
        ci = payload.get("correct_index")
        if isinstance(ci, bool) or not isinstance(ci, int) or not (0 <= ci < 4):
            return ValidationOutcome.rejected("correct_index must be an integer in 0..3")
        if not isinstance(payload.get("explanation"), str) or len(payload["explanation"].strip()) < 12:
            return ValidationOutcome.rejected("explanation must be substantive")
        if payload.get("item_id") in self.concepts:
            expected = self.concepts[payload["item_id"]]
            if payload.get("question") != expected["question"]:
                return ValidationOutcome.rejected("generator modified the immutable concept rubric question")
        return ValidationOutcome.passed()


def create_app(config=None):
    return KnowledgeBaseApp(config)
