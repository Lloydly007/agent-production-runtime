"""Small deterministic helpers: time, canonical JSON, hashing and atomic files."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def to_iso(ms: int | float | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat(timespec="milliseconds")


def canonical_json(value: Any) -> str:
    """Stable JSON for hashes and stored payloads (UTF-8, sorted keys, compact)."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    return sha256_bytes(text.encode("utf-8"))


def hash_json(value: Any) -> str:
    return sha256_text(canonical_json(value))


def sha256_file(path: Path | str, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def atomic_write_bytes(path: Path | str, data: bytes, *, readonly: bool = False) -> None:
    """Write a sibling temp file, fsync, then atomically replace the destination."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if readonly:
            os.chmod(tmp, 0o444)
        os.replace(tmp, target)
        if os.name != "nt":
            try:
                dir_fd = os.open(str(target.parent), os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def atomic_write_text(path: Path | str, text: str, *, readonly: bool = False) -> None:
    atomic_write_bytes(path, text.encode("utf-8"), readonly=readonly)


def atomic_write_json(path: Path | str, value: Any, *, indent: int | None = 2, readonly: bool = False) -> None:
    if indent is None:
        text = canonical_json(value) + "\n"
    else:
        text = json.dumps(value, ensure_ascii=False, indent=indent, sort_keys=True, allow_nan=False) + "\n"
    atomic_write_text(path, text, readonly=readonly)


def read_json(path: Path | str) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


class Clock:
    """Injectable millisecond clock. Tests may advance a fake clock explicitly."""

    def __init__(self, fn: Callable[[], int] | None = None):
        self._fn = fn or now_ms

    def now_ms(self) -> int:
        return int(self._fn())


def backoff_delay_ms(
    base_ms: int,
    factor: float,
    max_ms: int,
    attempt_no: int,
    jitter_fraction: float = 0.0,
    seed: str = "",
) -> int:
    raw = min(max_ms, base_ms * (factor ** max(0, attempt_no - 1)))
    if jitter_fraction <= 0:
        return int(round(raw))
    digest = hashlib.sha256(f"{seed}:{attempt_no}".encode("utf-8")).digest()
    unit = int.from_bytes(digest[:8], "big") / float(2**64 - 1)
    jitter = (unit * 2.0 - 1.0) * jitter_fraction * raw
    return max(0, int(round(raw + jitter)))


def safe_display_path(path: Path | str, base: Path) -> str:
    """Portable relative display path, never leaking a home directory intentionally."""
    try:
        return Path(path).resolve().relative_to(base.resolve()).as_posix()
    except Exception:
        return Path(path).name

