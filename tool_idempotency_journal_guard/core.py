"""Core idempotency key canonicalization, lease locking, and durable JSON journal."""
import hashlib
import json
import os
import secrets
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, Iterable, Optional, Tuple


class IdempotencyError(ValueError):
    """Base error for idempotency journal operations."""


class IdempotencyConflictError(IdempotencyError):
    """Raised when an explicit idempotency key is reused with different arguments."""


class JournalStatus(str, Enum):
    IN_FLIGHT = "in_flight"
    COMPLETED = "completed"
    FAILED = "failed"


class LeaseOutcome(str, Enum):
    EXECUTE = "execute"
    REPLAY = "replay"
    IN_FLIGHT = "in_flight"


def _canonicalize_value(val: Any, ignored_fields: frozenset) -> Any:
    if isinstance(val, dict):
        return {
            str(k): _canonicalize_value(v, ignored_fields)
            for k, v in sorted(val.items(), key=lambda kv: str(kv[0]))
            if str(k) not in ignored_fields
        }
    if isinstance(val, (list, tuple)):
        return [_canonicalize_value(item, ignored_fields) for item in val]
    if isinstance(val, (set, frozenset)):
        items = [_canonicalize_value(item, ignored_fields) for item in val]
        return sorted(items, key=lambda x: json.dumps(x, sort_keys=True))
    if isinstance(val, float) and val.is_integer():
        return int(val)
    return val


def canonical_idempotency_key(
    tool_name: str,
    args: Dict[str, Any],
    ignored_fields: Iterable[str] = (),
) -> Tuple[str, str]:
    """Compute (sha256_hex_key, canonical_args_json) for a tool invocation."""
    if not tool_name or not tool_name.strip():
        raise IdempotencyError("tool_name must be non-empty")
    ignored = frozenset(ignored_fields)
    canon_args = _canonicalize_value(args, ignored)
    args_json = json.dumps(canon_args, sort_keys=True, separators=(",", ":"))
    payload = f"{tool_name.strip()}::{args_json}".encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()
    return digest, args_json


@dataclass
class JournalEntry:
    """Durable state record for a single idempotency key."""

    idempotency_key: str
    tool_name: str
    args_hash: str
    status: JournalStatus
    caller_id: str
    lease_token: Optional[str]
    lease_expires_at: float
    created_at: float
    updated_at: float
    result_expires_at: float
    cached_result: Any = None
    last_error: Optional[str] = None
    retryable: bool = False
    attempts: int = 1

    def to_dict(self) -> Dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "tool_name": self.tool_name,
            "args_hash": self.args_hash,
            "status": self.status.value,
            "caller_id": self.caller_id,
            "lease_token": self.lease_token,
            "lease_expires_at": self.lease_expires_at,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "result_expires_at": self.result_expires_at,
            "cached_result": self.cached_result,
            "last_error": self.last_error,
            "retryable": self.retryable,
            "attempts": self.attempts,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "JournalEntry":
        return cls(
            idempotency_key=str(data["idempotency_key"]),
            tool_name=str(data["tool_name"]),
            args_hash=str(data["args_hash"]),
            status=JournalStatus(data["status"]),
            caller_id=str(data["caller_id"]),
            lease_token=data.get("lease_token"),
            lease_expires_at=float(data["lease_expires_at"]),
            created_at=float(data["created_at"]),
            updated_at=float(data["updated_at"]),
            result_expires_at=float(data["result_expires_at"]),
            cached_result=data.get("cached_result"),
            last_error=data.get("last_error"),
            retryable=bool(data.get("retryable", False)),
            attempts=int(data.get("attempts", 1)),
        )


@dataclass(frozen=True)
class AcquireDecision:
    """Decision returned by IdempotencyGuard.acquire_or_replay."""

    outcome: LeaseOutcome
    idempotency_key: str
    lease_token: Optional[str]
    cached_result: Any = None
    attempts: int = 1

    def to_dict(self) -> Dict[str, Any]:
        return {
            "outcome": self.outcome.value,
            "idempotency_key": self.idempotency_key,
            "lease_token": self.lease_token,
            "cached_result": self.cached_result,
            "attempts": self.attempts,
        }


class IdempotencyGuard:
    """Thread-process-safe idempotency journal with lease locking and file persistence."""

    def __init__(
        self,
        journal_path: Optional[str] = None,
        ignored_fields: Iterable[str] = (),
        default_lease_ttl_seconds: float = 60.0,
        default_result_ttl_seconds: float = 86400.0,
    ) -> None:
        self.journal_path = journal_path
        self.ignored_fields = tuple(ignored_fields)
        self.default_lease_ttl_seconds = default_lease_ttl_seconds
        self.default_result_ttl_seconds = default_result_ttl_seconds
        self._entries: Dict[str, JournalEntry] = {}
        if self.journal_path and os.path.exists(self.journal_path):
            self._load()

    def _load(self) -> None:
        assert self.journal_path is not None
        with open(self.journal_path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        self._entries = {
            k: JournalEntry.from_dict(v) for k, v in raw.items()
        }

    def _save(self) -> None:
        if not self.journal_path:
            return
        parent = os.path.dirname(os.path.abspath(self.journal_path))
        os.makedirs(parent, exist_ok=True)
        tmp_path = self.journal_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump({k: v.to_dict() for k, v in self._entries.items()}, fh, indent=2)
        os.replace(tmp_path, self.journal_path)

    def acquire_or_replay(
        self,
        tool_name: str,
        args: Dict[str, Any],
        caller_id: str,
        now: float,
        explicit_key: Optional[str] = None,
        lease_ttl_seconds: Optional[float] = None,
        result_ttl_seconds: Optional[float] = None,
    ) -> AcquireDecision:
        args_hash, _ = canonical_idempotency_key(tool_name, args, self.ignored_fields)
        key = explicit_key or args_hash
        lease_ttl = (
            lease_ttl_seconds
            if lease_ttl_seconds is not None
            else self.default_lease_ttl_seconds
        )
        res_ttl = (
            result_ttl_seconds
            if result_ttl_seconds is not None
            else self.default_result_ttl_seconds
        )

        existing = self._entries.get(key)
        if existing is not None:
            if existing.tool_name != tool_name or existing.args_hash != args_hash:
                raise IdempotencyConflictError(
                    f"Idempotency key '{key}' already bound to different tool or arguments"
                )
            if existing.status == JournalStatus.COMPLETED and now < existing.result_expires_at:
                return AcquireDecision(
                    outcome=LeaseOutcome.REPLAY,
                    idempotency_key=key,
                    lease_token=None,
                    cached_result=existing.cached_result,
                    attempts=existing.attempts,
                )
            if existing.status == JournalStatus.IN_FLIGHT and now < existing.lease_expires_at:
                return AcquireDecision(
                    outcome=LeaseOutcome.IN_FLIGHT,
                    idempotency_key=key,
                    lease_token=None,
                    attempts=existing.attempts,
                )
            if existing.status == JournalStatus.FAILED and not existing.retryable and now < existing.result_expires_at:
                return AcquireDecision(
                    outcome=LeaseOutcome.REPLAY,
                    idempotency_key=key,
                    lease_token=None,
                    cached_result={"error": existing.last_error, "retryable": False},
                    attempts=existing.attempts,
                )
            # Re-acquire expired lease or retryable failure
            token = secrets.token_hex(12)
            existing.status = JournalStatus.IN_FLIGHT
            existing.caller_id = caller_id
            existing.lease_token = token
            existing.lease_expires_at = now + lease_ttl
            existing.updated_at = now
            existing.result_expires_at = now + res_ttl
            existing.attempts += 1
            self._save()
            return AcquireDecision(
                outcome=LeaseOutcome.EXECUTE,
                idempotency_key=key,
                lease_token=token,
                attempts=existing.attempts,
            )

        token = secrets.token_hex(12)
        entry = JournalEntry(
            idempotency_key=key,
            tool_name=tool_name,
            args_hash=args_hash,
            status=JournalStatus.IN_FLIGHT,
            caller_id=caller_id,
            lease_token=token,
            lease_expires_at=now + lease_ttl,
            created_at=now,
            updated_at=now,
            result_expires_at=now + res_ttl,
        )
        self._entries[key] = entry
        self._save()
        return AcquireDecision(
            outcome=LeaseOutcome.EXECUTE,
            idempotency_key=key,
            lease_token=token,
            attempts=1,
        )

    def _verify_lease(self, key: str, lease_token: str) -> JournalEntry:
        entry = self._entries.get(key)
        if entry is None:
            raise IdempotencyError(f"Unknown idempotency key: {key}")
        if entry.status != JournalStatus.IN_FLIGHT or entry.lease_token != lease_token:
            raise IdempotencyError("Invalid or expired lease_token for commit")
        return entry

    def commit_success(
        self, key: str, lease_token: str, result: Any, now: float
    ) -> JournalEntry:
        entry = self._verify_lease(key, lease_token)
        entry.status = JournalStatus.COMPLETED
        entry.cached_result = result
        entry.lease_token = None
        entry.last_error = None
        entry.updated_at = now
        self._save()
        return entry

    def commit_failure(
        self,
        key: str,
        lease_token: str,
        error: str,
        retryable: bool,
        now: float,
    ) -> JournalEntry:
        entry = self._verify_lease(key, lease_token)
        entry.status = JournalStatus.FAILED
        entry.last_error = error
        entry.retryable = retryable
        entry.lease_token = None
        entry.updated_at = now
        self._save()
        return entry

    def prune_expired(self, now: float) -> int:
        to_remove = [
            k
            for k, e in self._entries.items()
            if e.status != JournalStatus.IN_FLIGHT and now >= e.result_expires_at
        ]
        for k in to_remove:
            del self._entries[k]
        if to_remove:
            self._save()
        return len(to_remove)

    def get_entry(self, key: str) -> Optional[JournalEntry]:
        return self._entries.get(key)
