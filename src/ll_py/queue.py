from __future__ import annotations

import marshal
import os
import struct
import threading
import time
import fcntl
import hashlib
from collections import Counter, deque
from pathlib import Path
from typing import Any, Protocol

_HEADER = struct.Struct("!BI")


class DurableSpool:
    """Length-prefixed binary log with native marshal payloads."""

    def __init__(self, path: str | None):
        self.path = Path(path) if path else None
        self._lock = threading.Lock()
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, item: dict[str, Any]) -> None:
        if not self.path:
            return
        data = marshal.dumps(item)
        with self._lock, self.path.open("ab") as fh:
            fh.write(_HEADER.pack(1, len(data)) + data)
            fh.flush()
            os.fsync(fh.fileno())

    def validate_writable(self) -> None:
        """Create and fsync the configured log before accepting runtime traffic."""
        if not self.path:
            return
        with self._lock, self.path.open("ab") as fh:
            fh.flush()
            os.fsync(fh.fileno())

    def acknowledge(self, update_id: int) -> None:
        if self.path:
            data = marshal.dumps({"update_id": update_id})
            with self._lock, self.path.open("ab") as fh:
                fh.write(_HEADER.pack(2, len(data)) + data)
                fh.flush()
                os.fsync(fh.fileno())

    def save_action_results(self, update_id: int, results: list[Any]) -> None:
        """Durably checkpoint successful API actions for a still-pending update."""
        if not self.path:
            return
        data = marshal.dumps({"update_id": update_id, "action_results": results})
        with self._lock, self.path.open("ab") as fh:
            fh.write(_HEADER.pack(3, len(data)) + data)
            fh.flush()
            os.fsync(fh.fileno())

    def replay(self) -> list[dict[str, Any]]:
        if not self.path or not self.path.exists():
            return []
        pending: dict[int, dict[str, Any]] = {}
        with self._lock, self.path.open("r+b") as fh:
            valid_end = 0
            while True:
                header = fh.read(_HEADER.size)
                if not header:
                    break
                if len(header) != _HEADER.size:
                    fh.truncate(valid_end)
                    fh.flush()
                    os.fsync(fh.fileno())
                    break
                kind, size = _HEADER.unpack(header)
                raw = fh.read(size)
                if len(raw) != size:
                    fh.truncate(valid_end)
                    fh.flush()
                    os.fsync(fh.fileno())
                    break
                try:
                    obj = marshal.loads(raw)
                    if not isinstance(obj, dict):
                        raise ValueError("spool frame payload must be an object")
                    if kind == 1 and "update_id" in obj:
                        update_id = int(obj["update_id"])
                        pending[update_id] = obj
                    elif kind == 2 and "update_id" in obj:
                        update_id = int(obj["update_id"])
                        pending.pop(update_id, None)
                    elif kind == 3 and "update_id" in obj:
                        update_id = int(obj["update_id"])
                        results = obj.get("action_results")
                        if update_id in pending and isinstance(results, list):
                            pending[update_id]["_action_results"] = results
                    else:
                        raise ValueError("unknown or malformed spool frame")
                except (EOFError, TypeError, ValueError, OverflowError):
                    # The log has no resynchronization marker. Discard this frame
                    # and its suffix, preserving only the known-good prefix.
                    fh.truncate(valid_end)
                    fh.flush()
                    os.fsync(fh.fileno())
                    break
                valid_end = fh.tell()
        return list(pending.values())


class DeadLetterQueue(DurableSpool):
    def __init__(self, path: str | None, max_bytes: int = 0):
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0:
            raise ValueError("dead-letter max_bytes must be a non-negative integer")
        super().__init__(path)
        self.max_bytes = max_bytes

    def append(self, item: dict[str, Any]) -> None:
        if not self.path:
            raise OSError("dead-letter queue is not configured")
        data = marshal.dumps(item)
        frame_size = _HEADER.size + len(data)
        with self._lock:
            current_size = self.path.stat().st_size if self.path.exists() else 0
            if self.max_bytes and current_size + frame_size > self.max_bytes:
                raise OSError("dead-letter queue size limit reached")
            with self.path.open("ab") as fh:
                fh.write(_HEADER.pack(1, len(data)) + data)
                fh.flush()
                os.fsync(fh.fileno())

    def records(self) -> list[dict[str, Any]]:
        """Read DLQ records without changing them; malformed tails fail closed."""
        return self.replay()

    def replay_into(self, queue: "BoundedQueue", *, limit: int | None = None) -> int:
        """Re-admit records to a bounded queue and rewrite the DLQ atomically."""
        records = self.records()
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            raise ValueError("limit must be a non-negative integer")
        moved, remaining = 0, []
        for item in records:
            if limit is not None and moved >= limit:
                remaining.append(item)
            elif queue.put(item):
                moved += 1
            else:
                remaining.append(item)
        if self.path:
            temporary = self.path.with_suffix(self.path.suffix + ".tmp")
            with temporary.open("wb") as handle:
                for item in remaining:
                    data = marshal.dumps(item)
                    handle.write(_HEADER.pack(1, len(data)) + data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
        return moved


class Metrics:
    _COUNTER_NAMES = (
        "queue_enqueued_total",
        "queue_rejected_total",
        "queue_processed_total",
        "queue_failed_total",
        "queue_retried_total",
        "dead_letters_total",
        "webhook_accepted_total",
        "webhook_rejected_total",
        "polling_requests_total",
        "polling_errors_total",
        "telegram_requests_total",
        "telegram_errors_total",
        "policy_errors_total",
        "policy_rejected_total",
        "dedup_evictions_total",
        "dead_letter_write_errors_total",
        "lease_lost_total",
        "polling_success_total",
        "shared_queue_errors_total",
        "spool_ack_errors_total",
        "updates_admitted_total",
        "updates_dead_lettered_total",
        "updates_duplicate_total",
        "updates_processed_total",
        "updates_rejected_total",
        "updates_retried_total",
        "webhook_requests_total",
        "worker_restarts_total",
    )

    def __init__(self):
        self._values = Counter()
        self._gauges: dict[str, float] = {}
        self._lock = threading.Lock()

    def inc(self, name: str, value: int = 1):
        with self._lock:
            self._values[name] += value

    def set_gauge(self, name: str, value: int | float):
        with self._lock:
            self._gauges[name] = value

    def render(self) -> str:
        with self._lock:
            counters = "".join(
                f"# TYPE ll_py_{k} counter\nll_py_{k} {v}\n"
                for k in sorted(set(self._COUNTER_NAMES) | self._values.keys())
                for v in (self._values.get(k, 0),)
            )
            gauges = "".join(
                f"# TYPE ll_py_{k} gauge\nll_py_{k} {v}\n"
                for k in sorted(self._gauges)
                for v in (self._gauges[k],)
            )
            return counters + gauges


class BoundedQueue:
    def __init__(self, capacity: int):
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self._items, self.capacity, self._cv = deque(), capacity, threading.Condition()
        self._inflight = 0

    def put(
        self, item: dict[str, Any], block: bool = False, timeout: float | None = None
    ) -> bool:
        """Add an item, waiting for capacity when ``block`` is true."""
        with self._cv:
            if not block:
                if len(self._items) + self._inflight >= self.capacity:
                    return False
            else:
                deadline = None if timeout is None else time.monotonic() + timeout
                while len(self._items) + self._inflight >= self.capacity:
                    remaining = (
                        None if deadline is None else deadline - time.monotonic()
                    )
                    if remaining is not None and remaining <= 0:
                        return False
                    self._cv.wait(remaining)
            self._items.append(item)
            self._cv.notify_all()
            return True

    def get(self, timeout: float = 1.0, *, track_inflight: bool = False):
        with self._cv:
            end = time.monotonic() + timeout
            while not self._items:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    return None
                self._cv.wait(remaining)
            item = self._items.popleft()
            if track_inflight:
                self._inflight += 1
            self._cv.notify_all()
            return item

    def put_back(self, item: dict[str, Any], *, from_inflight: bool = False) -> None:
        """Reinsert work already removed by a worker, even during shutdown."""
        with self._cv:
            if from_inflight and self._inflight:
                self._inflight -= 1
            self._items.appendleft(item)
            self._cv.notify_all()

    def task_done(self) -> None:
        """Release one worker slot after an item has been durably completed."""
        with self._cv:
            if self._inflight:
                self._inflight -= 1
            self._cv.notify_all()

    @property
    def inflight(self) -> int:
        with self._cv:
            return self._inflight

    def __len__(self):
        with self._cv:
            return len(self._items)


class SharedQueueBackend(Protocol):
    """Durable per-owner inbox operations required by shared queue routing."""

    def enqueue(self, owner: str, item: dict[str, Any]) -> bool: ...

    def pending(self, owner: str) -> list[dict[str, Any]]: ...

    def acknowledge(self, owner: str, update_id: int) -> None: ...


class FileSharedQueueBackend:
    """Cross-process inboxes on a shared filesystem with flock and atomic files.

    All members must see the same directory and the filesystem must implement
    cross-process flock and durable append semantics. This is not a network
    coordination service; callers may supply another SharedQueueBackend.
    """

    def __init__(self, directory: str):
        if not directory:
            raise ValueError("shared queue directory is required")
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def _inbox(self, owner: str) -> Path:
        if not isinstance(owner, str) or not owner:
            raise ValueError("queue owner must be a non-empty string")
        name = hashlib.sha256(owner.encode("utf-8")).hexdigest()
        return self.directory / f"{name}.inbox"

    def _locked(self):
        handle = (self.directory / ".queue.lock").open("a+b")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        return handle

    @staticmethod
    def _unlock(handle) -> None:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()

    def enqueue(self, owner: str, item: dict[str, Any]) -> bool:
        if not isinstance(item, dict) or isinstance(item.get("update_id"), bool) or not isinstance(item.get("update_id"), int):
            return False
        lock = self._locked()
        try:
            DurableSpool(str(self._inbox(owner))).append(item)
            return True
        except (OSError, TypeError, ValueError):
            return False
        finally:
            self._unlock(lock)

    def pending(self, owner: str) -> list[dict[str, Any]]:
        lock = self._locked()
        try:
            return DurableSpool(str(self._inbox(owner))).replay()
        finally:
            self._unlock(lock)

    def acknowledge(self, owner: str, update_id: int) -> None:
        lock = self._locked()
        try:
            DurableSpool(str(self._inbox(owner))).acknowledge(update_id)
        finally:
            self._unlock(lock)


def _fnv1a_32(value: bytes) -> int:
    result = 2166136261
    for byte in value:
        result = ((result ^ byte) * 16777619) & 0xFFFFFFFF
    return result


class SharedQueueCoordinator:
    """Route updates to a deterministic node inbox and replay until acked.

    Membership is an explicit, static snapshot supplied by the caller. Each
    owner should run one consumer for its node ID; this class does not discover
    members or provide a heartbeat registry.
    """

    def __init__(
        self,
        node_id: str,
        members: list[str] | tuple[str, ...],
        backend: SharedQueueBackend,
    ):
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("node_id must be a non-empty string")
        if not all(isinstance(member, str) and member for member in members):
            raise ValueError("members must contain non-empty node IDs")
        if members and node_id not in members:
            raise ValueError("node_id must be included in the configured members")
        self.node_id = node_id
        self.members = tuple(sorted(set(members)))
        self.backend = backend
        self._delivered: set[int] = set()
        self._lock = threading.Lock()

    def owner_for_key(self, key: str) -> str:
        nodes = self.members or (self.node_id,)
        return max(nodes, key=lambda node: _fnv1a_32(key.encode() + b"\0" + node.encode()))

    @staticmethod
    def _routing_key(item: dict[str, Any]) -> str:
        update = item.get("update", {})
        kind = next(
            (key for key, value in update.items() if key != "update_id" and isinstance(value, dict)),
            "update",
        ) if isinstance(update, dict) else "update"
        return f"{kind}:{item['update_id']}"

    def enqueue(self, item: dict[str, Any]) -> bool:
        try:
            owner = self.owner_for_key(self._routing_key(item))
        except (KeyError, TypeError, ValueError):
            return False
        try:
            return self.backend.enqueue(owner, item)
        except Exception:
            return False

    def drain_owned(self, local_queue: BoundedQueue, *, limit: int | None = None) -> int:
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            raise ValueError("limit must be a non-negative integer")
        with self._lock:
            pending = self.backend.pending(self.node_id)
            admitted = 0
            for item in pending:
                update_id = item.get("update_id")
                if update_id in self._delivered:
                    continue
                if limit is not None and admitted >= limit:
                    break
                if not local_queue.put(item):
                    break
                self._delivered.add(update_id)
                admitted += 1
            return admitted

    def acknowledge(self, update_id: int) -> None:
        self.backend.acknowledge(self.node_id, update_id)
        with self._lock:
            self._delivered.discard(update_id)

    def reset_delivered(self) -> None:
        """Allow unacknowledged inbox records to be requeued after restart."""
        with self._lock:
            self._delivered.clear()
