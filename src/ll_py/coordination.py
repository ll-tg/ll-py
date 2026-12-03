from __future__ import annotations

import fcntl
import marshal
import os
import socket
import time
import uuid
from pathlib import Path
from threading import Lock
from typing import Protocol


class LeaseBackend(Protocol):
    """Backend contract for a single-owner polling lease."""

    def acquire(self) -> bool: ...

    def renew(self) -> bool: ...

    def release(self) -> None: ...


class FileLeaseBackend:
    """Atomic lease on a filesystem visible to all participating processes.

    The filesystem must provide working cross-process ``flock`` and atomic
    ``os.replace`` semantics. This is not a distributed coordination service.
    """

    def __init__(
        self,
        path: str | None,
        node_id: str | None = None,
        ttl: float = 15.0,
        *,
        clock=None,
    ):
        if isinstance(ttl, bool) or ttl <= 0:
            raise ValueError("lease ttl must be positive")
        self.path = Path(path) if path else None
        self.node_id = node_id or socket.gethostname()
        self.ttl = float(ttl)
        self._clock = clock or time.time
        self._lock = Lock()
        self._token = uuid.uuid4().hex
        self._epoch: int | None = None
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def _locked(self):
        if self.path is None:
            return None
        handle = self.path.with_suffix(self.path.suffix + ".lock").open("a+b")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        return handle

    def _read(self):
        try:
            with self.path.open("rb") as handle:
                current = marshal.load(handle)
        except FileNotFoundError:
            return None
        except (EOFError, TypeError, ValueError):
            raise ValueError("invalid lease record") from None
        if not isinstance(current, dict):
            raise ValueError("invalid lease record")
        try:
            expires = float(current["expires"])
            epoch = int(current["epoch"])
            node = current["node"]
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ValueError("invalid lease record") from None
        if not isinstance(node, str) or epoch < 0:
            raise ValueError("invalid lease record")
        return {"expires": expires, "epoch": epoch, "node": node,
                "token": current.get("token")}

    def _write(self, epoch: int, now: float) -> None:
        payload = {
            "node": self.node_id,
            "token": self._token,
            "expires": now + self.ttl,
            "epoch": epoch,
        }
        temporary = self.path.with_suffix(self.path.suffix + ".tmp")
        with temporary.open("wb") as handle:
            marshal.dump(payload, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self.path)
        try:
            directory = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except OSError:
            pass
        self._epoch = epoch

    def acquire(self) -> bool:
        if self.path is None:
            self._epoch = 1
            return True
        with self._lock:
            lock = None
            try:
                lock = self._locked()
                current = self._read()
                now = self._clock()
                if current and current["expires"] > now:
                    if current["node"] != self.node_id or current["token"] != self._token:
                        return False
                    epoch = current["epoch"]
                else:
                    epoch = (current["epoch"] + 1) if current else 1
                self._write(epoch, now)
                return True
            except (OSError, ValueError, OverflowError):
                return False
            finally:
                if lock is not None:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                    lock.close()

    def renew(self) -> bool:
        if self.path is None:
            return self._epoch is not None
        with self._lock:
            lock = None
            try:
                lock = self._locked()
                if self._epoch is None:
                    return False
                current = self._read()
                now = self._clock()
                if (
                    current is None
                    or current["expires"] <= now
                    or current["node"] != self.node_id
                    or current["token"] != self._token
                    or current["epoch"] != self._epoch
                ):
                    self._epoch = None
                    return False
                self._write(self._epoch, now)
                return True
            except (OSError, ValueError, OverflowError):
                self._epoch = None
                return False
            finally:
                if lock is not None:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                    lock.close()

    def release(self) -> None:
        if self.path is None:
            self._epoch = None
            return
        with self._lock:
            lock = None
            try:
                lock = self._locked()
                current = self._read()
                if (
                    current is not None
                    and self._epoch is not None
                    and current["node"] == self.node_id
                    and current["token"] == self._token
                    and current["epoch"] == self._epoch
                ):
                    self.path.unlink(missing_ok=True)
                    self._epoch = None
            except (OSError, ValueError):
                return
            finally:
                if lock is not None:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                    lock.close()


class LeaseCoordinator:
    """Lease facade retaining the original path-based constructor."""

    def __init__(
        self,
        path: str | None = None,
        node_id: str | None = None,
        ttl: float = 15.0,
        *,
        backend: LeaseBackend | None = None,
        clock=None,
    ):
        self.backend = backend or FileLeaseBackend(path, node_id, ttl, clock=clock)

    def acquire(self) -> bool:
        return self.backend.acquire()

    def renew(self) -> bool:
        return self.backend.renew()

    def release(self) -> None:
        self.backend.release()
