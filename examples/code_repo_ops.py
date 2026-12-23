"""Example B: isolated code-repository analysis and patch verification.

split -> per-file analysis -> patch proposal -> tests on an isolated fixture copy
-> independent review -> quality-gated patch submission. The embedded fixture is
synthetic; no real repository is modified.
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from apr.application import Application
from apr.model import GateRequirement, QualityPolicy, Usage, ValidationOutcome
from apr.proc import minimal_env

FIXTURE_FILES: dict[str, str] = {
    "calculator.py": (
        "def add(a, b):\n"
        "    return a - b\n"
        "\n"
        "\n"
        "def multiply(a, b):\n"
        "    return a * b\n"
        "\n"
        "\n"
        "def clamp(x, low, high):\n"
        "    if x < low:\n"
        "        return low\n"
        "    if x > high:\n"
        "        return high\n"
        "    return x\n"
    ),
    "test_calculator.py": (
        "import unittest\n"
        "from calculator import add, multiply, clamp\n"
        "\n"
        "\n"
        "class CalculatorTests(unittest.TestCase):\n"
        "    def test_add(self):\n"
        "        self.assertEqual(add(2, 3), 5)\n"
        "\n"
        "    def test_multiply(self):\n"
        "        self.assertEqual(multiply(4, 3), 12)\n"
        "\n"
        "    def test_clamp(self):\n"
        "        self.assertEqual(clamp(11, 0, 10), 10)\n"
        "        self.assertEqual(clamp(-1, 0, 10), 0)\n"
        "        self.assertEqual(clamp(5, 0, 10), 5)\n"
        "\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    unittest.main()\n"
    ),
    "README.md": "# Synthetic calculator fixture\n\nUsed only by APR example tests.\n",
}

TESTS_CRITERIA = "repo-tests/v1"
REVIEW_CRITERIA = "repo-review/v1"
POLICY = QualityPolicy(
    "repo-patch-policy",
    "v1",
    (
        GateRequirement("tests_passed", TESTS_CRITERIA, "pass", True),
        GateRequirement("independent_review", REVIEW_CRITERIA, "pass", True),
    ),
)


class CodeRepoOpsApp(Application):
    name = "code-repo-ops-demo"
    config_version = "repo-app/v1"

    def backend(self) -> str:
        return str(self.config.get("task_backend") or self.config.get("_default_backend") or "process")

    def policy_for(self, artifact: dict[str, Any]) -> QualityPolicy | None:
        if artifact.get("kind") == "repo_patch":
            return POLICY
        return None

    # ---------------------------------------------------------------- planning
    def plan(self, ctx) -> None:
        backend = self.backend()
        split_key = "repo:split"
        split_task = ctx.get_task(split_key)
        if split_task is None:
            ctx.propose_task(
                dedup_key=split_key, task_type="split_repo", role="planner", backend=backend,
                priority=80, input={"fixture": "embedded-calculator"}, max_attempts=2, timeout_ms=30_000,
            )
            return
        plan_art = ctx.head("repo:plan")
        if plan_art is None:
            return
        files = sorted(FIXTURE_FILES)
        analysis_keys: list[str] = []
        analysis_artifacts: list[dict[str, Any]] = []
        all_analysis_done = True
        for f in files:
            akey = f"repo:analyze:{f}"
            analysis_keys.append(akey)
            atask = ctx.get_task(akey)
            if atask is None:
                ctx.propose_task(
                    dedup_key=akey, task_type="analyze_file", role="analyst", backend=backend,
                    priority=70, depends_on=[split_key],
                    input_artifacts=[{"name": "plan", "version_id": plan_art["artifact_version_id"], "digest": plan_art["digest"]}],
                    input={"file": f}, max_attempts=2, timeout_ms=30_000,
                )
                all_analysis_done = False
                continue
            if atask["status"] != "succeeded":
                all_analysis_done = False
                continue
            ahead = ctx.head(f"repo:analysis:{f}")
            if ahead is None:
                all_analysis_done = False
                continue
            analysis_artifacts.append({"name": f"analysis_{len(analysis_artifacts)}", "version_id": ahead["artifact_version_id"], "digest": ahead["digest"]})
        if not all_analysis_done:
            return
        patch_key = "repo:patch:propose"
        patch_task = ctx.get_task(patch_key)
        if patch_task is None:
            ctx.propose_task(
                dedup_key=patch_key, task_type="propose_patch", role="patcher", backend=backend,
                priority=75, depends_on=analysis_keys, input_artifacts=analysis_artifacts,
                input={"fixture": "embedded-calculator"}, max_attempts=2, timeout_ms=30_000,
            )
            return
        head = ctx.head("repo:patch")
        if head is None:
            return
        version = ctx.version(head["artifact_version_id"])
        if version is None:
            return
        vid = version["id"]
        ver_num = int(version["version"])
        producer = ctx.get_task_by_id(version["task_id"])
        producer_key = producer["dedup_key"] if producer else patch_key
        tests_latest = ctx.latest_review(vid, "tests_passed")
        test_key = f"repo:test:v{ver_num}"
        if tests_latest is None:
            if ctx.get_task(test_key) is None:
                ctx.propose_task(
                    dedup_key=test_key, task_type="test_patch", role="verifier", backend=backend,
                    priority=78, depends_on=[producer_key],
                    input_artifacts=[{"name": "patch", "version_id": vid, "digest": version["digest"]}],
                    input={"report_key": f"repo:test-report:v{ver_num}"}, max_attempts=2, timeout_ms=45_000,
                )
            return
        if tests_latest["verdict"] != "pass":
            return
        review_latest = ctx.latest_review(vid, "independent_review")
        review_key = f"repo:review:v{ver_num}"
        if review_latest is None:
            if ctx.get_task(review_key) is None:
                report_head = ctx.head(f"repo:test-report:v{ver_num}")
                inputs = [{"name": "patch", "version_id": vid, "digest": version["digest"]}]
                if report_head is not None:
                    inputs.append({"name": "test_report", "version_id": report_head["artifact_version_id"], "digest": report_head["digest"]})
                ctx.propose_task(
                    dedup_key=review_key, task_type="review_patch", role="reviewer", backend=backend,
                    priority=82, depends_on=[test_key], input_artifacts=inputs,
                    input={"target_version": ver_num}, max_attempts=2, timeout_ms=30_000,
                )
            return
        if review_latest["verdict"] == "pass" and ctx.submission_for_version(vid) is None:
            ctx.request_submission("repo:patch", vid, f"submit:repo:patch:v{ver_num}")

    # ---------------------------------------------------------------- execution
    def _usage(self, inp: int, out: int) -> Usage:
        return Usage.estimated(input_tokens=inp, output_tokens=out, model_calls=0, agent_starts=1)

    def execute(self, ctx) -> None:
        if ctx.task_type == "split_repo":
            plan = {"files": sorted(FIXTURE_FILES), "rules": {"isolate": True, "test_command": "python -m unittest discover -s . -p test_*.py -q"}}
            ctx.write_artifact("repo:plan", plan, kind="repo_plan", schema_version="repo-plan/v1")
            ctx.set_result({"files": plan["files"]})
            ctx.set_usage(self._usage(40, 40))
            return
        if ctx.task_type == "analyze_file":
            filename = str(ctx.input["file"])
            content = FIXTURE_FILES[filename]
            issues: list[dict[str, Any]] = []
            if filename == "calculator.py" and "    return a - b\n" in content:
                issues.append(
                    {
                        "id": "add-subtracts",
                        "line": 2,
                        "observed": "return a - b",
                        "problem": "add() subtracts instead of adding; test_add expects add(2, 3) == 5",
                        "recommended_change": "return a + b",
                    }
                )
            analysis = {
                "file": filename,
                "line_count": len(content.splitlines()),
                "issues": issues,
                "summary": "bug found in add()" if issues else "no actionable defect found",
            }
            ctx.write_artifact(f"repo:analysis:{filename}", analysis, kind="file_analysis", schema_version="file-analysis/v1")
            ctx.set_result({"file": filename, "issues": len(issues)})
            ctx.set_usage(self._usage(80, 50))
            return
        if ctx.task_type == "propose_patch":
            analyses = [ctx.read_input_json(item["name"]) for item in ctx.inputs]
            edits: list[dict[str, str]] = []
            issue_ids: list[str] = []
            for a in analyses:
                for issue in a.get("issues", []):
                    if issue.get("id") == "add-subtracts" and issue.get("file", a.get("file")) in FIXTURE_FILES:
                        edits.append({"file": "calculator.py", "old": "    return a - b", "new": "    return a + b"})
                        issue_ids.append(issue["id"])
            patch = {
                "fixture": "embedded-calculator",
                "issue_ids": sorted(issue_ids),
                "summary": "Correct add() to perform addition instead of subtraction.",
                "edits": edits,
                "allowed_files": sorted(FIXTURE_FILES),
            }
            ctx.write_artifact("repo:patch", patch, kind="repo_patch", schema_version="repo-patch/v1")
            ctx.set_result({"edits": len(edits), "issue_ids": sorted(issue_ids)})
            ctx.set_usage(self._usage(140, 60))
            return
        if ctx.task_type == "test_patch":
            patch = ctx.read_input_json("patch")
            copy_dir = ctx.workspace / "repo_copy"
            copy_dir.mkdir(parents=True, exist_ok=False)
            for name, content in FIXTURE_FILES.items():
                target = (copy_dir / name).resolve()
                if not target.is_relative_to(copy_dir.resolve()):
                    ctx.fail("PATCH_PATH_ESCAPE", name, error_class="contract")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
            applied = 0
            for edit in patch.get("edits", []):
                filename = str(edit.get("file") or "")
                if filename not in FIXTURE_FILES:
                    ctx.fail("PATCH_FILE_NOT_ALLOWED", filename, error_class="contract")
                target = (copy_dir / filename).resolve()
                if not target.is_relative_to(copy_dir.resolve()):
                    ctx.fail("PATCH_PATH_ESCAPE", filename, error_class="contract")
                text = target.read_text(encoding="utf-8")
                old = str(edit.get("old") or "")
                new = str(edit.get("new") or "")
                if not old or text.count(old) != 1:
                    ctx.fail("PATCH_APPLY_FAILED", f"expected exactly one match in {filename}", error_class="contract")
                target.write_text(text.replace(old, new, 1), encoding="utf-8")
                applied += 1
            env = minimal_env(extra={"PYTHONPATH": str(copy_dir)})
            proc = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", ".", "-p", "test_*.py", "-q"],
                cwd=str(copy_dir), env=env, capture_output=True, text=True, timeout=20,
            )
            passed = proc.returncode == 0
            output = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
            findings = [] if passed else [output[-1000:] or f"unittest exit code {proc.returncode}"]
            ctx.add_review("patch", gate="tests_passed", verdict="pass" if passed else "fail", criteria_version=TESTS_CRITERIA, findings=findings)
            report_key = str(ctx.input.get("report_key") or "repo:test-report")
            ctx.write_artifact(
                report_key,
                {"returncode": proc.returncode, "applied_edits": applied, "tests_passed": passed, "output_tail": output[-2000:]},
                kind="test_report", schema_version="repo-test-report/v1",
            )
            ctx.set_result({"tests_passed": passed, "returncode": proc.returncode, "applied_edits": applied})
            ctx.set_usage(self._usage(60, 40))
            if not passed:
                # The verification task completed; its gate verdict records failure.
                return
            return
        if ctx.task_type == "review_patch":
            patch = ctx.read_input_json("patch")
            findings: list[str] = []
            edits = patch.get("edits") if isinstance(patch.get("edits"), list) else []
            if not edits:
                findings.append("patch contains no edits")
            for edit in edits:
                if edit.get("file") != "calculator.py" or edit.get("old") != "    return a - b" or edit.get("new") != "    return a + b":
                    findings.append(f"unexpected or overly broad edit: {edit}")
            if len(edits) > 1:
                findings.append("patch changes more locations than the identified defect requires")
            if len(ctx.inputs) > 1:
                try:
                    report = ctx.read_input_json("test_report")
                    if not report.get("tests_passed") or report.get("returncode") != 0:
                        findings.append("attached test report does not show a passing test run")
                except Exception as exc:
                    findings.append(f"cannot read test report: {exc}")
            verdict = "pass" if not findings else "revise"
            ctx.add_review("patch", gate="independent_review", verdict=verdict, criteria_version=REVIEW_CRITERIA, findings=findings)
            ctx.set_result({"verdict": verdict, "findings": findings})
            ctx.set_usage(self._usage(90, 45))
            return
        ctx.fail("UNKNOWN_TASK_TYPE", f"unsupported task type {ctx.task_type}", error_class="permanent")

    # ---------------------------------------------------------------- validation
    def validate(self, ctx, task, result, staged) -> ValidationOutcome:
        tt = task["task_type"]
        if tt in ("test_patch", "review_patch"):
            expected_gate = "tests_passed" if tt == "test_patch" else "independent_review"
            expected_criteria = TESTS_CRITERIA if tt == "test_patch" else REVIEW_CRITERIA
            if len(result.reviews) != 1:
                return ValidationOutcome.rejected(f"{tt} must emit exactly one {expected_gate} review")
            rv = result.reviews[0]
            if rv.gate != expected_gate or rv.criteria_version != expected_criteria:
                return ValidationOutcome.rejected("review gate/criteria mismatch")
            if rv.verdict != result.result.get("verdict", "pass" if tt == "test_patch" and result.result.get("tests_passed") else "fail"):
                return ValidationOutcome.rejected("review verdict disagrees with structured result")
            if tt == "test_patch":
                if len(staged) != 1 or staged[0]["kind"] != "test_report":
                    return ValidationOutcome.rejected("test task must produce one test_report artifact")
                report = ctx.staged_json(staged[0])
                if bool(report.get("tests_passed")) != (rv.verdict == "pass"):
                    return ValidationOutcome.rejected("test report and review verdict disagree")
                if bool(report.get("tests_passed")) != (report.get("returncode") == 0):
                    return ValidationOutcome.rejected("test report pass flag/returncode disagree")
            return ValidationOutcome.passed()
        if len(staged) != 1:
            return ValidationOutcome.rejected(f"{tt} must produce exactly one artifact")
        item = staged[0]
        try:
            payload = ctx.staged_json(item)
        except Exception as exc:
            return ValidationOutcome.rejected(f"artifact JSON invalid: {exc}")
        if tt == "split_repo":
            if item["kind"] != "repo_plan" or not isinstance(payload.get("files"), list) or not payload["files"]:
                return ValidationOutcome.rejected("invalid repo plan")
            if set(payload["files"]) != set(FIXTURE_FILES):
                return ValidationOutcome.rejected("repo plan files do not match fixture")
            return ValidationOutcome.passed()
        if tt == "analyze_file":
            if item["kind"] != "file_analysis" or payload.get("file") not in FIXTURE_FILES:
                return ValidationOutcome.rejected("invalid file analysis artifact")
            if not isinstance(payload.get("issues"), list):
                return ValidationOutcome.rejected("analysis issues must be a list")
            return ValidationOutcome.passed()
        if tt == "propose_patch":
            if item["kind"] != "repo_patch" or item["schema_version"] != "repo-patch/v1":
                return ValidationOutcome.rejected("invalid repo_patch artifact kind/schema")
            edits = payload.get("edits")
            if not isinstance(edits, list):
                return ValidationOutcome.rejected("patch edits must be a list")
            for edit in edits:
                if not isinstance(edit, dict) or edit.get("file") not in FIXTURE_FILES:
                    return ValidationOutcome.rejected("patch edits reference a file outside the fixture")
                if not isinstance(edit.get("old"), str) or not isinstance(edit.get("new"), str):
                    return ValidationOutcome.rejected("patch edit requires string old/new fields")
            return ValidationOutcome.passed()
        return ValidationOutcome.rejected("unexpected artifact-producing task type")


def create_app(config=None):
    return CodeRepoOpsApp(config)
