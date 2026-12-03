from __future__ import annotations

import math
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class AuditEntry:
    timestamp: float
    principal: str
    action: str
    decision: str


class AuditLog:
    """Thread-safe bounded audit log with optional append-only persistence."""

    def __init__(self, path: str | None = None, max_entries: int = 10_000):
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self.path = Path(path) if path else None
        self.max_entries = max_entries
        self._entries: list[AuditEntry] = []
        self._lock = threading.Lock()
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(self, principal: str, action: str, decision: str) -> AuditEntry:
        clean = lambda value: str(value).replace("\t", " ").replace("\r", " ").replace("\n", " ")
        entry = AuditEntry(time.time(), clean(principal), clean(action), clean(decision))
        with self._lock:
            self._entries.append(entry)
            self._entries = self._entries[-self.max_entries :]
            if self.path:
                line = f"{entry.timestamp:.6f}\t{entry.principal}\t{entry.action}\t{entry.decision}\n"
                with self.path.open("a", encoding="utf-8") as handle:
                    handle.write(line)
                    handle.flush()
                    os.fsync(handle.fileno())
        return entry

    def snapshot(self) -> list[AuditEntry]:
        with self._lock:
            return list(self._entries)


class ACL:
    """Capability ACL; policy callbacks may narrow but never grant access."""

    def __init__(self, audit: AuditLog | None = None):
        self.audit = audit or AuditLog()
        self._rules: dict[str, set[str]] = {}
        self._lock = threading.RLock()

    def grant(self, principal: str, capability: str) -> None:
        if not principal or not capability:
            raise ValueError("principal and capability are required")
        with self._lock:
            self._rules.setdefault(principal, set()).add(capability)

    def revoke(self, principal: str, capability: str) -> None:
        with self._lock:
            self._rules.get(principal, set()).discard(capability)

    def check(self, principal: str, capability: str, policy=None) -> bool:
        with self._lock:
            allowed = capability in self._rules.get(principal, set())
        if allowed and policy is not None:
            try:
                allowed = bool(policy(principal, capability))
            except Exception:
                allowed = False
        try:
            self.audit.record(principal, capability, "allowed" if allowed else "blocked")
        except OSError:
            return False
        return allowed


class BucketRateLimiter:
    """Process-local token buckets for policy-selected update costs.

    Buckets refill from ``time.monotonic``. The bucket table is bounded; when it
    reaches its limit, expired entries are reclaimed and new buckets fail closed
    if the table is still full.
    """

    def __init__(
        self,
        capacity: float = 30,
        refill_per_second: float = 30,
        *,
        max_buckets: int = 10_000,
    ):
        if (
            isinstance(capacity, bool)
            or not isinstance(capacity, (int, float))
            or not math.isfinite(capacity)
            or capacity <= 0
        ):
            raise ValueError("rate capacity must be positive")
        if (
            isinstance(refill_per_second, bool)
            or not isinstance(refill_per_second, (int, float))
            or not math.isfinite(refill_per_second)
            or refill_per_second <= 0
        ):
            raise ValueError("rate refill_per_second must be positive")
        if (
            isinstance(max_buckets, bool)
            or not isinstance(max_buckets, int)
            or max_buckets < 1
        ):
            raise ValueError("max_buckets must be a positive integer")
        self.capacity = float(capacity)
        self.refill_per_second = float(refill_per_second)
        self.max_buckets = max_buckets
        self._buckets: dict[str, tuple[float, float]] = {}
        self._lock = threading.Lock()

    def consume(self, bucket: str, cost: int) -> bool:
        """Consume ``cost`` tokens from ``bucket``; deny invalid/excess cost."""
        if not isinstance(bucket, str) or len(bucket) > 256:
            return False
        if isinstance(cost, bool) or not isinstance(cost, int) or cost < 1:
            return False
        if cost > self.capacity:
            return False

        now = time.monotonic()
        with self._lock:
            state = self._buckets.get(bucket)
            if state is None:
                if len(self._buckets) >= self.max_buckets:
                    expiry = max(1.0, 2 * self.capacity / self.refill_per_second)
                    self._buckets = {
                        key: value
                        for key, value in self._buckets.items()
                        if now - value[1] < expiry
                    }
                    if len(self._buckets) >= self.max_buckets:
                        return False
                tokens = self.capacity
            else:
                previous_tokens, previous_at = state
                elapsed = max(0.0, now - previous_at)
                tokens = min(
                    self.capacity,
                    previous_tokens + elapsed * self.refill_per_second,
                )
            if tokens < cost:
                self._buckets[bucket] = (tokens, now)
                return False
            self._buckets[bucket] = (tokens - cost, now)
            return True
