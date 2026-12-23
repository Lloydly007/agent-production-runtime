"""Content-addressed, immutable artifact storage and attempt workspaces."""
from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Any

from .errors import IntegrityError, ValidationError
from .util import Clock, atomic_write_bytes, sha256_file
from .model import ArtifactInput

HEX = set("0123456789abcdef")
EXTENSIONS = {
    "application/json": ".json",
    "text/plain": ".txt",
    "text/markdown": ".md",
    "application/octet-stream": ".bin",
}


class ArtifactStore:
    def __init__(self, runtime_dir: str | Path, *, max_artifact_bytes: int, clock: Clock | None = None):
        self.runtime_dir = Path(runtime_dir).resolve()
        self.blobs_dir = self.runtime_dir / "artifacts" / "blobs"
        self.tmp_dir = self.runtime_dir / "artifacts" / "tmp"
        self.work_root = self.runtime_dir / "work" / "attempts"
        self.max_artifact_bytes = int(max_artifact_bytes)
        self.clock = clock or Clock()
        for d in (self.blobs_dir, self.tmp_dir, self.work_root):
            d.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _validate_digest(digest: str) -> None:
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in HEX for c in digest):
            raise ValidationError("INVALID_DIGEST", f"artifact digest must be 64 lowercase hex chars: {digest!r}")

    def path_for(self, digest: str) -> Path:
        self._validate_digest(digest)
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        self._validate_digest(digest)
        return self.path_for(digest).is_file()

    def store_bytes(self, data: bytes) -> tuple[str, int]:
        if len(data) > self.max_artifact_bytes:
            raise ValidationError("ARTIFACT_TOO_LARGE", f"artifact exceeds {self.max_artifact_bytes} bytes")
        digest = hashlib.sha256(data).hexdigest()
        dest = self.path_for(digest)
        if dest.is_file():
            return digest, len(data)
        dest.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_bytes(dest, data, readonly=True)
        return digest, len(data)

    def ingest_file(self, workspace: Path, rel_path: str, *, declared_sha256: str | None = None) -> tuple[str, int]:
        """Copy a worker file into CAS while hashing the exact copied bytes.

        This avoids trusting a worker-declared hash and avoids TOCTOU between
        hash verification and persistence: the digest describes bytes already in
        the immutable store.
        """
        ws = Path(workspace).resolve()
        if not isinstance(rel_path, str) or not rel_path or "\x00" in rel_path:
            raise ValidationError("INVALID_ARTIFACT_PATH", "artifact path must be a non-empty relative path")
        p = Path(rel_path)
        if p.is_absolute() or p.anchor:
            raise ValidationError("INVALID_ARTIFACT_PATH", f"artifact path must be relative: {rel_path!r}")
        candidate = (ws / p).resolve()
        if not candidate.is_relative_to(ws):
            raise ValidationError("INVALID_ARTIFACT_PATH", f"artifact path escapes the attempt workspace: {rel_path!r}")
        if not candidate.exists() or not candidate.is_file():
            raise ValidationError("ARTIFACT_MISSING", f"declared artifact file does not exist: {rel_path!r}")
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix="ingest.", suffix=".tmp", dir=str(self.tmp_dir))
        tmp = Path(tmp_name)
        h = hashlib.sha256()
        size = 0
        try:
            with os.fdopen(fd, "wb") as out, open(candidate, "rb") as src:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > self.max_artifact_bytes:
                        raise ValidationError("ARTIFACT_TOO_LARGE", f"artifact {rel_path!r} exceeds {self.max_artifact_bytes} bytes")
                    h.update(chunk)
                    out.write(chunk)
                out.flush()
                os.fsync(out.fileno())
            if size == 0:
                raise ValidationError("EMPTY_ARTIFACT", f"artifact {rel_path!r} is empty")
            digest = h.hexdigest()
            if declared_sha256 is not None and declared_sha256 != digest:
                raise ValidationError("ARTIFACT_HASH_MISMATCH", f"declared hash does not match copied bytes for {rel_path!r}")
            dest = self.path_for(digest)
            if dest.is_file():
                tmp.unlink(missing_ok=True)
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                os.chmod(tmp, 0o444)
                os.replace(tmp, dest)
            return digest, size
        except BaseException:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def read_bytes(self, digest: str, *, max_bytes: int | None = None) -> bytes:
        self._validate_digest(digest)
        path = self.path_for(digest)
        if not path.is_file():
            raise IntegrityError("BLOB_MISSING", f"blob {digest} is missing from CAS")
        if max_bytes is not None and path.stat().st_size > max_bytes:
            raise ValidationError("ARTIFACT_READ_LIMIT", f"blob {digest} exceeds read limit {max_bytes}")
        return path.read_bytes()

    def read_json(self, digest: str, *, max_bytes: int | None = None) -> Any:
        import json

        raw = self.read_bytes(digest, max_bytes=max_bytes)
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise ValidationError("ARTIFACT_JSON_INVALID", f"artifact {digest} is not valid UTF-8 JSON: {exc}") from exc

    def read_text(self, digest: str, *, max_bytes: int | None = None) -> str:
        try:
            return self.read_bytes(digest, max_bytes=max_bytes).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValidationError("ARTIFACT_TEXT_INVALID", f"artifact {digest} is not valid UTF-8 text") from exc

    def create_workspace(self, attempt_id: str) -> Path:
        ws = self.work_root / attempt_id
        ws.mkdir(parents=True, exist_ok=False)
        (ws / "inputs").mkdir()
        (ws / "artifacts").mkdir()
        return ws

    def materialize_inputs(self, workspace: Path, inputs: list[dict[str, Any]]) -> list[ArtifactInput]:
        """Copy immutable input blobs into an attempt workspace under safe names."""
        ws = Path(workspace).resolve()
        result: list[ArtifactInput] = []
        for item in inputs:
            slot = str(item["name"])
            if any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-" for c in slot):
                raise ValidationError("INVALID_INPUT_SLOT", f"unsafe input artifact slot: {slot!r}")
            digest = str(item["digest"])
            data = self.read_bytes(digest)
            ext = EXTENSIONS.get(str(item.get("media_type") or ""), ".bin")
            rel = f"inputs/{slot}{ext}"
            dest = (ws / rel).resolve()
            if not dest.is_relative_to(ws):
                raise ValidationError("INVALID_INPUT_PATH", f"input path escapes workspace: {slot!r}")
            atomic_write_bytes(dest, data, readonly=True)
            result.append(
                ArtifactInput(
                    name=slot,
                    logical_key=str(item["logical_key"]),
                    artifact_version_id=str(item["artifact_version_id"]),
                    digest=digest,
                    kind=str(item["kind"]),
                    schema_version=str(item["schema_version"]),
                    media_type=str(item.get("media_type") or "application/octet-stream"),
                    metadata=item.get("metadata") if isinstance(item.get("metadata"), dict) else {},
                    path=rel,
                    size_bytes=len(data),
                )
            )
        return result

    def quarantine_workspace(self, attempt_id: str) -> None:
        ws = self.work_root / attempt_id
        if ws.exists():
            try:
                ws.rename(self.runtime_dir / "work" / (attempt_id + ".lost"))
            except OSError:
                pass

    def prune_workspaces(self, *, older_than_ms: int | None = None) -> dict[str, int]:
        """Delete old attempt workspaces. Must only be called when no host is active."""
        removed = 0
        kept = 0
        for child in list(self.work_root.iterdir()):
            if not child.is_dir():
                continue
            if older_than_ms is not None and child.stat().st_mtime * 1000 > older_than_ms:
                kept += 1
                continue
            try:
                self._rmtree(child)
                removed += 1
            except OSError:
                kept += 1
        return {"removed": removed, "kept": kept}

    @staticmethod
    def _rmtree(path: Path) -> None:
        def onerror(func, p, exc_info):
            try:
                os.chmod(p, 0o700)
                func(p)
            except Exception:
                pass

        shutil.rmtree(path, onerror=onerror)

    def verify_blobs(self, store) -> dict[str, Any]:
        """Recompute hashes of every referenced blob and check registry consistency."""
        rows = store._read(lambda conn: [dict(r) for r in conn.execute("SELECT digest, size_bytes FROM artifact_blobs ORDER BY digest").fetchall()])
        missing: list[str] = []
        corrupt: list[str] = []
        size_mismatch: list[str] = []
        checked_bytes = 0
        for row in rows:
            digest = str(row["digest"])
            path = self.path_for(digest)
            if not path.is_file():
                missing.append(digest)
                continue
            size = path.stat().st_size
            checked_bytes += size
            if size != int(row["size_bytes"]):
                size_mismatch.append(digest)
            if sha256_file(path) != digest:
                corrupt.append(digest)
        referenced = set(
            store._read(lambda conn: [str(r["digest"]) for r in conn.execute("SELECT DISTINCT digest FROM artifact_versions").fetchall()])
        )
        registered = {str(r["digest"]) for r in rows}
        return {
            "ok": not (missing or corrupt or size_mismatch) and referenced.issubset(registered),
            "blobs_checked": len(rows),
            "bytes_checked": checked_bytes,
            "missing": missing,
            "corrupt": corrupt,
            "size_mismatch": size_mismatch,
            "unregistered_referenced": sorted(referenced - registered),
        }
