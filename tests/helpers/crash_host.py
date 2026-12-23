"""Test-only host launcher that dies after the worker outbox exists, before ingest."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from apr.host import Host


def main() -> int:
    if len(sys.argv) < 2:
        raise SystemExit("usage: crash_host.py CONFIG")
    cfg = sys.argv[1]
    host = Host(cfg, acquire_lock=True, label="crash-test", test_hooks={"after_worker_finished": lambda attempt_id: os._exit(77)})
    host.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
