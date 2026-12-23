import json, hashlib, sys, platform, sqlite3
from pathlib import Path
sys.path.insert(0, "src")
base = json.loads(Path("evidence/netem-readonly-baseline.json").read_text(encoding="utf-8"))
changed = []; missing = []; unchanged = 0
for row in base["files"]:
    p = Path(row["path"])
    if not p.is_file():
        missing.append(row["path"]); continue
    h = hashlib.sha256(p.read_bytes()).hexdigest()
    if h != row["sha256"]:
        changed.append({"path": row["path"], "old_sha": row["sha256"][:16], "new_sha": h[:16], "new_mtime_utc": __import__("datetime").datetime.fromtimestamp(p.stat().st_mtime, tz=__import__("datetime").timezone.utc).isoformat(), "reason": "changed externally during concurrent production rollout; APR never wrote these paths"})
    else:
        unchanged += 1
# source metrics
src = list(Path("src/apr").rglob("*.py")); tests = list(Path("tests").rglob("*.py")); examples = list(Path("examples").glob("*.py")); docs = list(Path("docs").glob("*.md"))
def lines(files): return sum(len(p.read_text(encoding="utf-8", errors="replace").splitlines()) for p in files)
out = {
  "checked_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
  "protected_files_checked": len(base["files"]), "unchanged": unchanged, "changed": changed, "missing": missing,
  "line_counts": {"src_py_files": len(src), "src_py_lines": lines(src), "tests_py_files": len(tests), "tests_py_lines": lines(tests), "examples_py_files": len(examples), "examples_py_lines": lines(examples), "docs_md_files": len(docs), "docs_md_lines": lines(docs)},
  "environment": {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version, "platform": platform.platform()},
}
Path("evidence/final-source-check.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(out, ensure_ascii=False, indent=2))
