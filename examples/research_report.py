"""Example C: evidence-grounded research report production over synthetic sources."""
from __future__ import annotations

from typing import Any

from apr.application import Application
from apr.model import GateRequirement, QualityPolicy, Usage, ValidationOutcome

RESEARCH_QUESTION = "How does urban tree canopy reduce urban heat, and under what conditions?"
SOURCES: dict[str, dict[str, Any]] = {
    "field_cooling": {
        "id": "field_cooling",
        "title": "Controlled street-tree cooling trial (synthetic)",
        "reliability": 0.9,
        "text": (
            "Street trees reduced afternoon air temperature by 2.1 C in a controlled field trial. "
            "Shade accounted for much of the cooling during peak sun. "
            "The study measured 42 sites over one summer."
        ),
        "claim": "Street-tree canopy lowered afternoon air temperature by 2.1 C in the synthetic trial.",
        "caveat": "Single-summer field trial; effect sizes vary with climate and urban form.",
    },
    "evapotranspiration": {
        "id": "evapotranspiration",
        "title": "Canopy transpiration review (synthetic)",
        "reliability": 0.85,
        "text": (
            "Urban canopy cooling also occurs through evapotranspiration. "
            "Tree canopies release water vapor, converting sensible heat into latent heat. "
            "This effect is strongest when soil moisture is adequate."
        ),
        "claim": "Evapotranspiration adds cooling when soil moisture is adequate.",
        "caveat": "Cooling through transpiration depends on water availability and species traits.",
    },
    "equity": {
        "id": "equity",
        "title": "Urban canopy equity brief (synthetic)",
        "reliability": 0.8,
        "text": (
            "Canopy cover is unevenly distributed across neighborhoods. "
            "Low-income districts often have less shade and higher heat exposure. "
            "Planting programs therefore need explicit equity targets."
        ),
        "claim": "Uneven canopy cover concentrates heat exposure in lower-income neighborhoods.",
        "caveat": "Distributional data come from one synthetic municipal dataset.",
    },
    "maintenance": {
        "id": "maintenance",
        "title": "Young-tree establishment note (synthetic)",
        "reliability": 0.8,
        "text": (
            "Young urban trees require irrigation and pruning during establishment. "
            "Without maintenance, survival and canopy cooling decline within a few years. "
            "Budgeting for long-term care is essential."
        ),
        "claim": "Long-term irrigation and pruning are needed to sustain cooling benefits.",
        "caveat": "Establishment costs vary by city and planting program.",
    },
}

EVIDENCE_CRITERIA = "research-evidence/v1"
REVIEW_CRITERIA = "research-review/v1"
POLICY = QualityPolicy(
    "research-report-policy",
    "v1",
    (GateRequirement("independent_review", REVIEW_CRITERIA, "pass", True),),
)


class ResearchReportApp(Application):
    name = "research-report-demo"
    config_version = "research-app/v1"

    def backend(self) -> str:
        return str(self.config.get("task_backend") or "mock")

    def required_sources(self) -> list[str]:
        ids = self.config.get("source_ids") or list(SOURCES)
        return [sid for sid in ids if sid in SOURCES]

    def policy_for(self, artifact: dict[str, Any]) -> QualityPolicy | None:
        if artifact.get("kind") == "research_report":
            return POLICY
        return None

    def _usage(self, inp: int, out: int) -> Usage:
        return Usage.estimated(input_tokens=inp, output_tokens=out, model_calls=0, agent_starts=1)

    @staticmethod
    def _grounded_excerpt(text: str) -> str:
        for sentence in text.split(". "):
            sentence = sentence.strip()
            if sentence:
                return sentence if sentence.endswith(".") else sentence + "."
        return text

    # ---------------------------------------------------------------- planning
    def plan(self, ctx) -> None:
        backend = self.backend()
        required = self.required_sources()
        plan_key = "research:plan"
        if ctx.get_task(plan_key) is None:
            ctx.propose_task(
                dedup_key=plan_key, task_type="research_plan", role="planner", backend=backend,
                priority=90, input={"question": RESEARCH_QUESTION, "source_ids": required}, max_attempts=2, timeout_ms=30_000,
            )
            return
        plan_head = ctx.head("research:plan")
        if plan_head is None:
            return
        verify_keys: dict[str, str] = {}
        evidence_inputs: list[dict[str, Any]] = []
        all_verified = True
        for i, sid in enumerate(required):
            collect_key = f"research:collect:{sid}"
            collect_task = ctx.get_task(collect_key)
            if collect_task is None:
                ctx.propose_task(
                    dedup_key=collect_key, task_type="collect_source", role="researcher", backend=backend,
                    priority=70, depends_on=[plan_key],
                    input_artifacts=[{"name": "plan", "version_id": plan_head["artifact_version_id"], "digest": plan_head["digest"]}],
                    input={"source_id": sid}, max_attempts=2, timeout_ms=30_000,
                )
                all_verified = False
                continue
            if collect_task["status"] != "succeeded":
                all_verified = False
                continue
            ev_key = f"research:evidence:{sid}"
            ev_head = ctx.head(ev_key)
            if ev_head is None:
                all_verified = False
                continue
            ev_version = ctx.version(ev_head["artifact_version_id"])
            if ev_version is None:
                all_verified = False
                continue
            verify_key = f"research:verify:{sid}:v{ev_version['version']}"
            verify_task = ctx.get_task(verify_key)
            if verify_task is None:
                ctx.propose_task(
                    dedup_key=verify_key, task_type="verify_evidence", role="verifier", backend=backend,
                    priority=76, depends_on=[collect_key],
                    input_artifacts=[{"name": "evidence", "version_id": ev_version["id"], "digest": ev_version["digest"]}],
                    input={"source_id": sid}, max_attempts=2, timeout_ms=30_000,
                )
                all_verified = False
                continue
            latest_verify = ctx.latest_review(ev_version["id"], "evidence_verified")
            if latest_verify is None or latest_verify["verdict"] != "pass":
                all_verified = False
                continue
            verify_keys[sid] = verify_key
            evidence_inputs.append({"name": f"evidence_{i}", "version_id": ev_version["id"], "digest": ev_version["digest"]})
        if not all_verified:
            return
        analyze_key = "research:analyze"
        analyze_task = ctx.get_task(analyze_key)
        if analyze_task is None:
            ctx.propose_task(
                dedup_key=analyze_key, task_type="analyze_evidence", role="analyst", backend=backend,
                priority=78, depends_on=[verify_keys[s] for s in required], input_artifacts=evidence_inputs,
                input={"question": RESEARCH_QUESTION}, max_attempts=2, timeout_ms=30_000,
            )
            return
        if analyze_task["status"] != "succeeded":
            return
        analyze_head = ctx.head("research:analysis")
        if analyze_head is None:
            return
        report_head = ctx.head("research:report")
        if report_head is None:
            synth_key = "research:report:v1"
            if ctx.get_task(synth_key) is None:
                ctx.propose_task(
                    dedup_key=synth_key, task_type="synthesize_report", role="writer", backend=backend,
                    priority=80, depends_on=[analyze_key],
                    input_artifacts=[
                        {"name": "analysis", "version_id": analyze_head["artifact_version_id"], "digest": analyze_head["digest"]},
                        {"name": "plan", "version_id": plan_head["artifact_version_id"], "digest": plan_head["digest"]},
                    ],
                    input={"question": RESEARCH_QUESTION, "required_source_ids": required}, max_attempts=2, timeout_ms=30_000,
                )
            return
        version = ctx.version(report_head["artifact_version_id"])
        if version is None:
            return
        vid = version["id"]
        ver_num = int(version["version"])
        producer = ctx.get_task_by_id(version["task_id"])
        producer_key = producer["dedup_key"] if producer else "research:report:v1"
        reviews = ctx.reviews(vid, "independent_review")
        if not reviews:
            review_key = f"research:review:v{ver_num}"
            if ctx.get_task(review_key) is None:
                ctx.propose_task(
                    dedup_key=review_key, task_type="review_report", role="reviewer", backend=backend,
                    priority=84, depends_on=[producer_key],
                    input_artifacts=[
                        {"name": "report", "version_id": vid, "digest": version["digest"]},
                        {"name": "plan", "version_id": plan_head["artifact_version_id"], "digest": plan_head["digest"]},
                    ],
                    input={"target_version": ver_num, "required_source_ids": required}, max_attempts=2, timeout_ms=30_000,
                )
            return
        latest = ctx.latest_review(vid, "independent_review")
        if latest and latest["verdict"] == "pass":
            if ctx.submission_for_version(vid) is None:
                ctx.request_submission("research:report", vid, f"submit:research:report:v{ver_num}")
            return
        if latest and latest["verdict"] in ("revise", "fail"):
            revise_key = f"research:revise:v{ver_num}"
            if ctx.get_task(revise_key) is None:
                ctx.propose_task(
                    dedup_key=revise_key, task_type="revise_report", role="writer", backend=backend,
                    priority=88, depends_on=[f"research:review:v{ver_num}"],
                    input_artifacts=[{"name": "report", "version_id": vid, "digest": version["digest"]}],
                    input={"expected_base_version_id": vid, "findings": latest["findings"], "required_source_ids": required},
                    max_attempts=2, timeout_ms=30_000, is_rework=True,
                )

    # ---------------------------------------------------------------- execution
    def execute(self, ctx) -> None:
        if ctx.task_type == "research_plan":
            plan = {
                "question": ctx.input["question"],
                "source_ids": list(self.required_sources()),
                "subquestions": [
                    "What physical mechanisms cool urban air?",
                    "Which conditions modify the cooling effect?",
                    "What implementation and equity constraints matter?",
                ],
            }
            ctx.write_artifact("research:plan", plan, kind="research_plan", schema_version="research-plan/v1")
            ctx.set_result({"source_count": len(plan["source_ids"])})
            ctx.set_usage(self._usage(60, 60))
            return
        if ctx.task_type == "collect_source":
            sid = str(ctx.input["source_id"])
            src = SOURCES[sid]
            evidence = {
                "source_id": sid,
                "title": src["title"],
                "reliability": src["reliability"],
                "quoted_excerpt": self._grounded_excerpt(src["text"]),
                "source_text": src["text"],
                "claim": src["claim"],
                "caveat": src["caveat"],
            }
            ctx.write_artifact(f"research:evidence:{sid}", evidence, kind="evidence_record", schema_version="evidence/v1")
            ctx.set_result({"source_id": sid})
            ctx.set_usage(self._usage(140, 80))
            return
        if ctx.task_type == "verify_evidence":
            evidence = ctx.read_input_json("evidence")
            sid = str(evidence.get("source_id"))
            findings: list[str] = []
            if sid not in SOURCES:
                findings.append(f"unknown source_id {sid}")
            else:
                src = SOURCES[sid]
                if evidence.get("quoted_excerpt") not in src["text"]:
                    findings.append("quoted excerpt is not a verbatim substring of the source")
                if float(evidence.get("reliability") or 0) < 0.75:
                    findings.append("source reliability below minimum 0.75")
                if not str(evidence.get("claim") or "").strip():
                    findings.append("claim is empty")
            verdict = "pass" if not findings else "fail"
            ctx.add_review("evidence", gate="evidence_verified", verdict=verdict, criteria_version=EVIDENCE_CRITERIA, findings=findings)
            ctx.set_result({"source_id": sid, "verdict": verdict, "findings": findings})
            ctx.set_usage(self._usage(70, 35))
            return
        if ctx.task_type == "analyze_evidence":
            items = [ctx.read_input_json(i["name"]) for i in ctx.inputs]
            findings: list[dict[str, Any]] = []
            limitations: list[str] = []
            for ev in items:
                findings.append({"claim": ev["claim"], "source_ids": [ev["source_id"]], "evidence_quotes": [ev["quoted_excerpt"]]})
                if ev.get("caveat"):
                    limitations.append(f"{ev['source_id']}: {ev['caveat']}")
            analysis = {
                "question": ctx.input["question"],
                "findings": findings,
                "limitations": limitations,
                "mechanisms": ["shade", "evapotranspiration"],
                "conditions": ["adequate soil moisture", "long-term maintenance"],
            }
            ctx.write_artifact("research:analysis", analysis, kind="research_analysis", schema_version="research-analysis/v1")
            ctx.set_result({"findings": len(findings), "limitations": len(limitations)})
            ctx.set_usage(self._usage(180, 110))
            return
        if ctx.task_type in ("synthesize_report", "revise_report"):
            if ctx.task_type == "revise_report":
                report = ctx.read_input_json("report")
                analysis = None
                # Revision relies on the structured findings captured in the previous report
                # and fills every required source omitted by the first synthesis.
                required = list(ctx.input.get("required_source_ids") or self.required_sources())
                citations = {str(c.get("source_id")): c for c in report.get("citations", []) if isinstance(c, dict)}
                for sid in required:
                    if sid not in citations:
                        src = SOURCES[sid]
                        citations[sid] = {"source_id": sid, "title": src["title"], "claim": src["claim"], "caveat": src["caveat"]}
                report["citations"] = [citations[sid] for sid in sorted(citations)]
                report["limitations"] = list({*report.get("limitations", []), *[SOURCES[s]["caveat"] for s in required]})
                report["revision_note"] = "Added missing source citations and limitations identified by independent review."
                base_id = ctx.inputs[0]["artifact_version_id"]
                ctx.write_artifact("research:report", report, kind="research_report", schema_version="research-report/v1", base_version_id=base_id, metadata={"revision_of": base_id})
                ctx.set_result({"revision": True, "citations": len(report["citations"])})
                ctx.set_usage(self._usage(210, 120))
                return
            analysis = ctx.read_input_json("analysis")
            plan = ctx.read_input_json("plan")
            required = [sid for sid in plan.get("source_ids", []) if sid in SOURCES]
            # First synthesis intentionally cites only the first three sources; the
            # independent reviewer is expected to catch the missing fourth source.
            cited_ids = required[:-1] if len(required) > 1 else required
            report = {
                "title": "Urban tree canopy and urban heat: a short evidence synthesis",
                "question": plan.get("question"),
                "executive_summary": "Tree canopy cools urban streets through shade and evapotranspiration, but benefits depend on water, maintenance and equitable planting.",
                "key_findings": [f["claim"] for f in analysis.get("findings", [])],
                "mechanisms": analysis.get("mechanisms", []),
                "conditions": analysis.get("conditions", []),
                "limitations": analysis.get("limitations", []),
                "citations": [{"source_id": sid, "title": SOURCES[sid]["title"], "claim": SOURCES[sid]["claim"], "caveat": SOURCES[sid]["caveat"]} for sid in cited_ids],
            }
            ctx.write_artifact("research:report", report, kind="research_report", schema_version="research-report/v1")
            ctx.set_result({"citations": len(report["citations"]), "draft": "initial"})
            ctx.set_usage(self._usage(240, 180))
            return
        if ctx.task_type == "review_report":
            report = ctx.read_input_json("report")
            plan = ctx.read_input_json("plan")
            required = list(ctx.input.get("required_source_ids") or plan.get("source_ids") or self.required_sources())
            cited = {str(c.get("source_id")) for c in report.get("citations", []) if isinstance(c, dict)}
            findings: list[str] = []
            missing = [sid for sid in required if sid not in cited]
            if missing:
                findings.append("missing source citations: " + ", ".join(missing))
            unknown = sorted(cited - set(SOURCES))
            if unknown:
                findings.append("citations contain unknown sources: " + ", ".join(unknown))
            if not report.get("executive_summary") or not report.get("key_findings"):
                findings.append("report lacks an executive summary or key findings")
            verdict = "pass" if not findings else "revise"
            ctx.add_review("report", gate="independent_review", verdict=verdict, criteria_version=REVIEW_CRITERIA, findings=findings)
            ctx.set_result({"verdict": verdict, "findings": findings})
            ctx.set_usage(self._usage(120, 50))
            return
        ctx.fail("UNKNOWN_TASK_TYPE", f"unsupported task type {ctx.task_type}", error_class="permanent")

    # ---------------------------------------------------------------- validation
    def validate(self, ctx, task, result, staged) -> ValidationOutcome:
        tt = task["task_type"]
        if tt in ("verify_evidence", "review_report"):
            gate = "evidence_verified" if tt == "verify_evidence" else "independent_review"
            criteria = EVIDENCE_CRITERIA if tt == "verify_evidence" else REVIEW_CRITERIA
            if len(result.reviews) != 1:
                return ValidationOutcome.rejected(f"{tt} must emit exactly one review")
            rv = result.reviews[0]
            if rv.gate != gate or rv.criteria_version != criteria:
                return ValidationOutcome.rejected("review gate or criteria mismatch")
            if rv.verdict != result.result.get("verdict"):
                return ValidationOutcome.rejected("review verdict disagrees with result")
            return ValidationOutcome.passed()
        if len(staged) != 1:
            return ValidationOutcome.rejected(f"{tt} must produce exactly one artifact")
        item = staged[0]
        try:
            payload = ctx.staged_json(item)
        except Exception as exc:
            return ValidationOutcome.rejected(f"artifact JSON invalid: {exc}")
        if tt == "research_plan":
            if item["kind"] != "research_plan" or not isinstance(payload.get("source_ids"), list) or not payload["source_ids"]:
                return ValidationOutcome.rejected("invalid research plan")
            return ValidationOutcome.passed()
        if tt == "collect_source":
            sid = payload.get("source_id")
            if item["kind"] != "evidence_record" or sid not in SOURCES:
                return ValidationOutcome.rejected("unknown evidence source")
            if payload.get("quoted_excerpt") not in SOURCES[sid]["text"]:
                return ValidationOutcome.rejected("evidence quote is not grounded in the source text")
            if not isinstance(payload.get("claim"), str) or not payload["claim"].strip():
                return ValidationOutcome.rejected("evidence claim is empty")
            return ValidationOutcome.passed()
        if tt == "analyze_evidence":
            if item["kind"] != "research_analysis" or not isinstance(payload.get("findings"), list) or not payload["findings"]:
                return ValidationOutcome.rejected("analysis requires non-empty findings")
            for finding in payload["findings"]:
                sids = finding.get("source_ids") if isinstance(finding, dict) else None
                if not isinstance(sids, list) or not sids or any(s not in SOURCES for s in sids):
                    return ValidationOutcome.rejected("analysis finding cites an invalid source")
                if not isinstance(finding.get("claim"), str) or not finding["claim"].strip():
                    return ValidationOutcome.rejected("analysis finding claim is empty")
            return ValidationOutcome.passed()
        if tt in ("synthesize_report", "revise_report"):
            if item["kind"] != "research_report" or item["schema_version"] != "research-report/v1":
                return ValidationOutcome.rejected("invalid research report artifact kind/schema")
            if not isinstance(payload.get("title"), str) or not payload["title"].strip():
                return ValidationOutcome.rejected("report title is empty")
            if not isinstance(payload.get("executive_summary"), str) or not payload["executive_summary"].strip():
                return ValidationOutcome.rejected("report executive summary is empty")
            if not isinstance(payload.get("key_findings"), list) or not payload["key_findings"]:
                return ValidationOutcome.rejected("report key_findings is empty")
            citations = payload.get("citations")
            if not isinstance(citations, list):
                return ValidationOutcome.rejected("report citations must be a list")
            for c in citations:
                if not isinstance(c, dict) or c.get("source_id") not in SOURCES:
                    return ValidationOutcome.rejected("report cites an unknown source")
            return ValidationOutcome.passed()
        return ValidationOutcome.rejected("unexpected artifact-producing task type")


def create_app(config=None):
    return ResearchReportApp(config)
