"""JSON configuration loading, validation and resolved path settings."""
from __future__ import annotations

import copy
import importlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .errors import ConfigError
from .util import hash_json


DEFAULTS: dict[str, Any] = {
    "runtime_dir": "runs/default",
    "application": None,
    "application_config": {},
    "backends": {"mock": {"type": "mock"}},
    "default_backend": None,
    "python_paths": [],
    "scheduler": {
        "max_running": 4,
        "lease_ms": 10_000,
        "heartbeat_interval_ms": None,
        "poll_interval_ms": 40,
        "aging_per_second": 1.0,
        "aging_cap": 100.0,
        "role_limits": {},
        "role_wip_limits": {},
        "max_pending": 1_000,
        "upstream_guards": [],
        "retry": {
            "base_delay_ms": 100,
            "factor": 2.0,
            "max_delay_ms": 10_000,
            "jitter_fraction": 0.0,
            "retryable_classes": ["transient", "rate_limited", "timeout", "resource", "backend"],
        },
    },
    "budgets": {},
    "quality": {
        "max_artifact_bytes": 16 * 1024 * 1024,
        "max_validation_text_bytes": 1024 * 1024,
    },
    "runtime": {
        "exit_when_idle": False,
        "idle_grace_ms": 700,
        "metrics_interval_ms": 100,
        "db_busy_retry_ms": 1500,
        "min_free_disk_mb": 50,
        "cancel_grace_ms": 1200,
        "work_retention_hours": 24,
        "keep_successful_workspaces": False,
    },
    "supervisor": {
        "host_epoch_seconds": 60.0,
        "drain_grace_seconds": 15.0,
        "max_host_rss_mb": 768.0,
        "min_free_disk_mb": 100.0,
        "failure_threshold": 2,
        "restart_backoff_ms": 500,
        "max_restart_backoff_ms": 10_000,
        "heartbeat_stale_seconds": 30.0,
        "max_epochs": None,
        "stop_on_idle": True,
        "pause_on_circuit_breaker": True,
        "host_start_timeout_seconds": 10.0,
    },
}


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def _require_number(value: Any, name: str, *, minimum: float | None = None, integer: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError("INVALID_CONFIG", f"{name} must be a number")
    if integer and int(value) != value:
        raise ConfigError("INVALID_CONFIG", f"{name} must be an integer")
    if minimum is not None and value < minimum:
        raise ConfigError("INVALID_CONFIG", f"{name} must be >= {minimum}")
    return value


@dataclass(frozen=True)
class SchedulerSettings:
    max_running: int
    lease_ms: int
    heartbeat_interval_ms: int
    poll_interval_ms: int
    aging_per_second: float
    aging_cap: float
    role_limits: dict[str, int]
    role_wip_limits: dict[str, int]
    max_pending: int
    upstream_guards: tuple[dict[str, Any], ...]
    retry_base_delay_ms: int
    retry_factor: float
    retry_max_delay_ms: int
    retry_jitter_fraction: float
    retryable_classes: frozenset[str]


@dataclass(frozen=True)
class RuntimeSettings:
    exit_when_idle: bool
    idle_grace_ms: int
    metrics_interval_ms: int
    db_busy_retry_ms: int
    min_free_disk_mb: float
    cancel_grace_ms: int
    work_retention_hours: float
    keep_successful_workspaces: bool


@dataclass(frozen=True)
class QualitySettings:
    max_artifact_bytes: int
    max_validation_text_bytes: int


@dataclass(frozen=True)
class SupervisorSettings:
    host_epoch_seconds: float
    drain_grace_seconds: float
    max_host_rss_mb: float
    min_free_disk_mb: float
    failure_threshold: int
    restart_backoff_ms: int
    max_restart_backoff_ms: int
    heartbeat_stale_seconds: float
    max_epochs: int | None
    stop_on_idle: bool
    pause_on_circuit_breaker: bool
    host_start_timeout_seconds: float


@dataclass
class ResolvedConfig:
    path: Path
    config_dir: Path
    runtime_dir: Path
    application: str
    application_config: dict[str, Any]
    backends: dict[str, dict[str, Any]]
    default_backend: str
    python_paths: list[Path]
    scheduler: SchedulerSettings
    budgets: dict[str, dict[str, Any]]
    quality: QualitySettings
    runtime: RuntimeSettings
    supervisor: SupervisorSettings
    raw: dict[str, Any] = field(repr=False)
    config_hash: str

    @property
    def db_path(self) -> Path:
        return self.runtime_dir / "apr.sqlite"

    @property
    def state_dir(self) -> Path:
        return self.runtime_dir / "state"

    @property
    def log_dir(self) -> Path:
        return self.runtime_dir / "logs"

    @property
    def work_dir(self) -> Path:
        return self.runtime_dir / "work" / "attempts"

    @property
    def artifacts_dir(self) -> Path:
        return self.runtime_dir / "artifacts"

    def public_snapshot(self) -> dict[str, Any]:
        """Non-secret configuration summary persisted for auditability."""
        return {
            "config_hash": self.config_hash,
            "application": self.application,
            "application_config_keys": sorted(self.application_config.keys()),
            "default_backend": self.default_backend,
            "backends": {k: {"type": v.get("type")} for k, v in self.backends.items()},
            "scheduler": {"max_running": self.scheduler.max_running, "lease_ms": self.scheduler.lease_ms},
        }


def _parse_scheduler(raw: dict[str, Any]) -> SchedulerSettings:
    max_running = int(_require_number(raw.get("max_running"), "scheduler.max_running", minimum=1, integer=True))
    lease_ms = int(_require_number(raw.get("lease_ms"), "scheduler.lease_ms", minimum=100, integer=True))
    hb = raw.get("heartbeat_interval_ms")
    heartbeat = int(_require_number(hb, "scheduler.heartbeat_interval_ms", minimum=10, integer=True)) if hb is not None else max(20, lease_ms // 3)
    if heartbeat >= lease_ms:
        raise ConfigError("INVALID_CONFIG", "scheduler.heartbeat_interval_ms must be smaller than lease_ms")
    poll = int(_require_number(raw.get("poll_interval_ms"), "scheduler.poll_interval_ms", minimum=5, integer=True))
    aging_rate = float(_require_number(raw.get("aging_per_second"), "scheduler.aging_per_second", minimum=0))
    aging_cap = float(_require_number(raw.get("aging_cap"), "scheduler.aging_cap", minimum=0))
    role_limits: dict[str, int] = {}
    for role, val in (raw.get("role_limits") or {}).items():
        role_limits[str(role)] = int(_require_number(val, f"scheduler.role_limits.{role}", minimum=0, integer=True))
    role_wip: dict[str, int] = {}
    for role, val in (raw.get("role_wip_limits") or {}).items():
        role_wip[str(role)] = int(_require_number(val, f"scheduler.role_wip_limits.{role}", minimum=1, integer=True))
    max_pending = int(_require_number(raw.get("max_pending"), "scheduler.max_pending", minimum=1, integer=True))
    guards: list[dict[str, Any]] = []
    for i, g in enumerate(raw.get("upstream_guards") or []):
        if not isinstance(g, dict) or not g.get("upstream_role") or not g.get("downstream_role"):
            raise ConfigError("INVALID_CONFIG", f"scheduler.upstream_guards[{i}] requires upstream_role and downstream_role")
        limit = int(_require_number(g.get("max_downstream_ready"), f"scheduler.upstream_guards[{i}].max_downstream_ready", minimum=1, integer=True))
        guards.append({"upstream_role": str(g["upstream_role"]), "downstream_role": str(g["downstream_role"]), "max_downstream_ready": limit})
    retry = raw.get("retry") or {}
    retry_base = int(_require_number(retry.get("base_delay_ms"), "scheduler.retry.base_delay_ms", minimum=0, integer=True))
    retry_factor = float(_require_number(retry.get("factor"), "scheduler.retry.factor", minimum=1.0))
    retry_max = int(_require_number(retry.get("max_delay_ms"), "scheduler.retry.max_delay_ms", minimum=0, integer=True))
    jitter = float(_require_number(retry.get("jitter_fraction"), "scheduler.retry.jitter_fraction", minimum=0.0))
    if jitter > 1.0:
        raise ConfigError("INVALID_CONFIG", "scheduler.retry.jitter_fraction must be <= 1")
    classes = retry.get("retryable_classes")
    if not isinstance(classes, list) or not all(isinstance(x, str) for x in classes):
        raise ConfigError("INVALID_CONFIG", "scheduler.retry.retryable_classes must be a list of strings")
    return SchedulerSettings(
        max_running=max_running,
        lease_ms=lease_ms,
        heartbeat_interval_ms=heartbeat,
        poll_interval_ms=poll,
        aging_per_second=aging_rate,
        aging_cap=aging_cap,
        role_limits=role_limits,
        role_wip_limits=role_wip,
        max_pending=max_pending,
        upstream_guards=tuple(guards),
        retry_base_delay_ms=retry_base,
        retry_factor=retry_factor,
        retry_max_delay_ms=retry_max,
        retry_jitter_fraction=jitter,
        retryable_classes=frozenset(classes),
    )


def load_config(path: str | Path) -> ResolvedConfig:
    p = Path(path).expanduser().resolve()
    if not p.is_file():
        raise ConfigError("CONFIG_NOT_FOUND", f"configuration file not found: {p}")
    try:
        user_raw = json.loads(p.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ConfigError("INVALID_CONFIG_JSON", f"cannot parse {p}: {exc}") from exc
    if not isinstance(user_raw, dict):
        raise ConfigError("INVALID_CONFIG", "configuration root must be a JSON object")
    raw = _deep_merge(DEFAULTS, user_raw)
    config_dir = p.parent
    runtime_dir_raw = raw.get("runtime_dir")
    if not isinstance(runtime_dir_raw, str) or not runtime_dir_raw.strip():
        raise ConfigError("INVALID_CONFIG", "runtime_dir must be a non-empty string")
    runtime_dir = (config_dir / runtime_dir_raw).resolve()
    app_spec = raw.get("application")
    if not isinstance(app_spec, str) or ":" not in app_spec:
        raise ConfigError("INVALID_CONFIG", "application must be 'module:attribute'")
    app_config = raw.get("application_config")
    if not isinstance(app_config, dict):
        raise ConfigError("INVALID_CONFIG", "application_config must be an object")
    backends = raw.get("backends")
    if not isinstance(backends, dict) or not backends:
        raise ConfigError("INVALID_CONFIG", "backends must be a non-empty object")
    for name, spec in backends.items():
        if not isinstance(spec, dict) or not isinstance(spec.get("type"), str):
            raise ConfigError("INVALID_CONFIG", f"backends.{name} must be an object with type")
    default_backend = raw.get("default_backend") or next(iter(backends))
    if default_backend not in backends:
        raise ConfigError("INVALID_CONFIG", f"default_backend {default_backend!r} is not configured")
    python_paths: list[Path] = []
    for item in raw.get("python_paths") or []:
        if not isinstance(item, str):
            raise ConfigError("INVALID_CONFIG", "python_paths entries must be strings")
        python_paths.append((config_dir / item).resolve())
    budgets_raw = raw.get("budgets") or {}
    if not isinstance(budgets_raw, dict):
        raise ConfigError("INVALID_CONFIG", "budgets must be an object")
    budgets: dict[str, dict[str, Any]] = {}
    for key, b in budgets_raw.items():
        if not isinstance(b, dict):
            raise ConfigError("INVALID_CONFIG", f"budgets.{key} must be an object")
        clean: dict[str, Any] = {}
        for field_name in ("max_input_tokens", "max_output_tokens", "max_total_tokens", "max_model_calls"):
            if b.get(field_name) is not None:
                clean[field_name] = int(_require_number(b[field_name], f"budgets.{key}.{field_name}", minimum=0, integer=True))
        clean["allow_estimated"] = bool(b.get("allow_estimated", False))
        budgets[str(key)] = clean
    q = raw["quality"]
    quality = QualitySettings(
        max_artifact_bytes=int(_require_number(q.get("max_artifact_bytes"), "quality.max_artifact_bytes", minimum=1, integer=True)),
        max_validation_text_bytes=int(_require_number(q.get("max_validation_text_bytes"), "quality.max_validation_text_bytes", minimum=0, integer=True)),
    )
    rt = raw["runtime"]
    runtime = RuntimeSettings(
        exit_when_idle=bool(rt.get("exit_when_idle", False)),
        idle_grace_ms=int(_require_number(rt.get("idle_grace_ms"), "runtime.idle_grace_ms", minimum=0, integer=True)),
        metrics_interval_ms=int(_require_number(rt.get("metrics_interval_ms"), "runtime.metrics_interval_ms", minimum=10, integer=True)),
        db_busy_retry_ms=int(_require_number(rt.get("db_busy_retry_ms"), "runtime.db_busy_retry_ms", minimum=0, integer=True)),
        min_free_disk_mb=float(_require_number(rt.get("min_free_disk_mb"), "runtime.min_free_disk_mb", minimum=0)),
        cancel_grace_ms=int(_require_number(rt.get("cancel_grace_ms"), "runtime.cancel_grace_ms", minimum=0, integer=True)),
        work_retention_hours=float(_require_number(rt.get("work_retention_hours"), "runtime.work_retention_hours", minimum=0.0001)),
        keep_successful_workspaces=bool(rt.get("keep_successful_workspaces", False)),
    )
    sp = raw["supervisor"]
    max_epochs = sp.get("max_epochs")
    supervisor = SupervisorSettings(
        host_epoch_seconds=float(_require_number(sp.get("host_epoch_seconds"), "supervisor.host_epoch_seconds", minimum=0.05)),
        drain_grace_seconds=float(_require_number(sp.get("drain_grace_seconds"), "supervisor.drain_grace_seconds", minimum=0.05)),
        max_host_rss_mb=float(_require_number(sp.get("max_host_rss_mb"), "supervisor.max_host_rss_mb", minimum=1.0)),
        min_free_disk_mb=float(_require_number(sp.get("min_free_disk_mb"), "supervisor.min_free_disk_mb", minimum=0.0)),
        failure_threshold=int(_require_number(sp.get("failure_threshold"), "supervisor.failure_threshold", minimum=1, integer=True)),
        restart_backoff_ms=int(_require_number(sp.get("restart_backoff_ms"), "supervisor.restart_backoff_ms", minimum=0, integer=True)),
        max_restart_backoff_ms=int(_require_number(sp.get("max_restart_backoff_ms"), "supervisor.max_restart_backoff_ms", minimum=0, integer=True)),
        heartbeat_stale_seconds=float(_require_number(sp.get("heartbeat_stale_seconds"), "supervisor.heartbeat_stale_seconds", minimum=0.05)),
        max_epochs=int(_require_number(max_epochs, "supervisor.max_epochs", minimum=1, integer=True)) if max_epochs is not None else None,
        stop_on_idle=bool(sp.get("stop_on_idle", True)),
        pause_on_circuit_breaker=bool(sp.get("pause_on_circuit_breaker", True)),
        host_start_timeout_seconds=float(_require_number(sp.get("host_start_timeout_seconds"), "supervisor.host_start_timeout_seconds", minimum=0.05)),
    )
    if supervisor.max_restart_backoff_ms < supervisor.restart_backoff_ms:
        raise ConfigError("INVALID_CONFIG", "supervisor.max_restart_backoff_ms must be >= restart_backoff_ms")
    return ResolvedConfig(
        path=p,
        config_dir=config_dir,
        runtime_dir=runtime_dir,
        application=app_spec,
        application_config=app_config,
        backends={str(k): copy.deepcopy(v) for k, v in backends.items()},
        default_backend=str(default_backend),
        python_paths=python_paths,
        scheduler=_parse_scheduler(raw["scheduler"]),
        budgets=budgets,
        quality=quality,
        runtime=runtime,
        supervisor=supervisor,
        raw=raw,
        config_hash=hash_json(raw),
    )


def load_application(cfg: ResolvedConfig):
    """Import the configured application factory and instantiate it."""
    import sys

    for p in cfg.python_paths:
        if str(p) not in sys.path:
            sys.path.insert(0, str(p))
    module_name, _, attr = cfg.application.partition(":")
    try:
        module = importlib.import_module(module_name)
        factory = getattr(module, attr)
        app = factory(copy.deepcopy(cfg.application_config))
    except Exception as exc:
        raise ConfigError("APPLICATION_LOAD_FAILED", f"cannot load {cfg.application}: {type(exc).__name__}: {exc}") from exc
    from .application import Application

    if not isinstance(app, Application):
        for attr_name in ("plan", "execute", "validate"):
            if not hasattr(app, attr_name):
                raise ConfigError("APPLICATION_CONTRACT", f"application object {type(app).__name__} lacks {attr_name}()")
    return app
