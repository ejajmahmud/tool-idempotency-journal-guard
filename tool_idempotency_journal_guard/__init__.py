"""Tool Idempotency Journal Guard: canonical SHA-256 keys, lease locks, and result replay."""
from .core import (
    AcquireDecision,
    IdempotencyConflictError,
    IdempotencyError,
    IdempotencyGuard,
    JournalEntry,
    JournalStatus,
    LeaseOutcome,
    canonical_idempotency_key,
)

__version__ = "0.1.0"
__all__ = [
    "AcquireDecision",
    "IdempotencyConflictError",
    "IdempotencyError",
    "IdempotencyGuard",
    "JournalEntry",
    "JournalStatus",
    "LeaseOutcome",
    "canonical_idempotency_key",
]
