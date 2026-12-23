"""Cross-process advisory file lock used for single-controller enforcement."""
from __future__ import annotations

import os
import time
from pathlib import Path

from .errors import ControllerLockError


class FileLock:
    """Non-blocking, process-lifetime exclusive lock (msvcrt on Windows, flock on POSIX).

    The lock is released automatically by the OS if the process exits or crashes.
    The owner marker in the file is diagnostic only; correctness comes from the OS lock.
    """

    def __init__(self, path: Path | str, label: str = "controller"):
        self.path = Path(path)
        self.label = label
        self._fd: int | None = None
        self.owner: dict | None = None

    def acquire(self, owner: dict | None = None) -> "FileLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b" ")
                    os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            try:
                prior = self.path.read_text(encoding="utf-8", errors="replace").strip()
            except OSError:
                prior = ""
            os.close(fd)
            raise ControllerLockError(
                "CONTROLLER_LOCKED",
                f"{self.label} lock is already held at {self.path}" + (f" by {prior}" if prior else ""),
            ) from exc
        os.lseek(fd, 0, os.SEEK_SET)
        os.ftruncate(fd, 0)
        # Keep one byte present for msvcrt's byte-range lock; JSON diagnostics follow it.
        marker = (owner or {"pid": os.getpid(), "acquired_at_ms": int(time.time() * 1000)})
        import json

        os.write(fd, b" " + json.dumps(marker, ensure_ascii=False).encode("utf-8"))
        os.fsync(fd)
        self._fd = fd
        self.owner = marker
        return self

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                try:
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl

                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            os.close(fd)

    def __enter__(self) -> "FileLock":
        return self.acquire()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()

