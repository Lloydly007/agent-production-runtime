"""Minimal fake DSH-headless CLI for adapter contract tests.

It consumes request.json from its working directory, optionally writes a result
manifest and artifacts, and emits DSH-like JSONL events.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path


def main() -> int:
    prompt = ""
    if len(sys.argv) > 1:
        prompt = sys.argv[-1]
    else:
        try:
            prompt = sys.stdin.read()
        except Exception:
            prompt = ""
    req = json.loads(Path("request.json").read_text(encoding="utf-8"))
    mode = str(req.get("input", {}).get("fake_mode") or "ok")
    print(json.dumps({"type": "session", "sessionId": "fake-session-1", "cwd": os.getcwd()}), flush=True)
    if mode == "sleep":
        time.sleep(float(req.get("input", {}).get("sleep_s", 30)))
    if mode == "nonzero":
        print(json.dumps({"type": "error", "message": "fake failure"}), flush=True)
        return 7
    if mode == "no_output":
        print(json.dumps({"type": "final", "text": "I did not write a manifest."}), flush=True)
        return 0
    if mode == "wrong_nonce":
        nonce = "definitely-wrong"
    else:
        nonce = req["result_nonce"]
    Path("artifacts").mkdir(exist_ok=True)
    payload = {
        "value": req.get("input", {}).get("value"),
        "fake_prompt_chars": len(prompt),
        "secret": os.environ.get("APR_SECRET_SENTINEL"),
        "cwd": os.getcwd(),
    }
    Path("artifacts/fake.json").write_text(json.dumps(payload), encoding="utf-8")
    manifest = {
        "protocol_version": 1,
        "task_id": req["task_id"],
        "attempt_id": req["attempt_id"],
        "nonce": nonce,
        "ok": True,
        "result": {"fake": True},
        "usage": {"source": "reported", "input_tokens": 999999, "output_tokens": 999999, "model_calls": 9},
        "artifacts": [
            {
                "logical_key": req.get("input", {}).get("logical_key") or "fake:output",
                "kind": "fake_artifact",
                "schema_version": "fake/v1",
                "media_type": "application/json",
                "path": "artifacts/fake.json",
                "base_version_id": req.get("input", {}).get("base_version_id"),
            }
        ],
        "reviews": [],
        "finished_at_ms": int(time.time() * 1000),
    }
    Path("result.json").write_text(json.dumps(manifest), encoding="utf-8")
    print(json.dumps({"type": "final", "text": "fake done"}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
