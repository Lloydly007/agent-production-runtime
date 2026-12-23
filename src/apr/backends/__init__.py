"""Backend registry and factory for JSON configuration."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from ..config import ResolvedConfig
from ..errors import ConfigError
from .base import Backend
from .dsh_headless import DSHHeadlessBackend
from .mock import MockBackend
from .process import ProcessBackend

BACKEND_TYPES = {
    "mock": MockBackend,
    "process": ProcessBackend,
    "dsh_headless": DSHHeadlessBackend,
}


def build_backends(cfg: ResolvedConfig) -> dict[str, Backend]:
    out: dict[str, Backend] = {}
    for name, spec in cfg.backends.items():
        typ = str(spec.get("type"))
        cls = BACKEND_TYPES.get(typ)
        if cls is None:
            raise ConfigError("UNKNOWN_BACKEND_TYPE", f"backends.{name}.type={typ!r} is not one of {sorted(BACKEND_TYPES)}")
        out[name] = cls(name, spec, config_dir=cfg.config_dir)
    return out
