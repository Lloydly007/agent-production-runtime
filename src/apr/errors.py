"""Typed exceptions used across APR."""
from __future__ import annotations


class AprError(Exception):
    """Base error with a stable machine-readable code."""

    def __init__(self, code: str, message: str = ""):
        self.code = code
        self.message = message or code
        super().__init__(f"{code}: {self.message}" if message else code)


class ConfigError(AprError):
    pass


class ValidationError(AprError):
    pass


class NotFoundError(AprError):
    pass


class StateError(AprError):
    pass


class LeaseError(AprError):
    pass


class LeaseExpired(LeaseError):
    pass


class LeaseMismatch(LeaseError):
    pass


class IdempotencyConflict(AprError):
    pass


class ArtifactConflict(AprError):
    pass


class IntegrityError(AprError):
    pass


class BackpressureError(AprError):
    pass


class ControllerLockError(AprError):
    pass


class StorageUnavailableError(AprError):
    pass


class BudgetExceededError(AprError):
    pass


class WorkerFailure(Exception):
    """Raised by application handlers to report a classified, structured failure."""

    def __init__(
        self,
        code: str,
        message: str = "",
        error_class: str = "permanent",
        retryable: bool | None = None,
    ):
        self.code = code
        self.message = message or code
        self.error_class = error_class
        self.retryable = retryable
        super().__init__(f"{code}: {self.message}" if message else code)


class ExecutionCancelled(Exception):
    """Cooperative cancellation signal for in-process / worker handlers."""

    def __init__(self, reason: str = "cancelled"):
        self.reason = reason
        super().__init__(reason)
