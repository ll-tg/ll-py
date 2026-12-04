"""Small process-local scheduler for native asyncio callbacks."""

from __future__ import annotations

import asyncio
import inspect
import math
from collections.abc import Callable


class IntervalScheduler:
    """Run callbacks repeatedly; each callback is awaited before its next run."""

    def __init__(self) -> None:
        self._tasks: list[tuple[float, Callable[[], object]]] = []
        self._running: list[asyncio.Task[None]] = []

    def add(self, every_seconds: float, run: Callable[[], object]) -> None:
        """Register a callback; invalid intervals or callbacks are ignored."""
        if (
            not isinstance(every_seconds, (int, float))
            or not math.isfinite(every_seconds)
            or every_seconds <= 0
        ):
            return
        if not callable(run):
            return
        self._tasks.append((float(every_seconds), run))

    def start(self) -> None:
        """Start registered tasks once; callbacks begin after their interval."""
        if self._running:
            return
        self._running = [
            asyncio.create_task(self._run(every, callback))
            for every, callback in self._tasks
        ]

    async def stop(self) -> None:
        """Cancel and await all scheduler tasks and active callbacks."""
        tasks, self._running = self._running, []
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    async def _run(every: float, callback: Callable[[], object]) -> None:
        while True:
            await asyncio.sleep(every)
            try:
                result = callback()
                if inspect.isawaitable(result):
                    await result
            except asyncio.CancelledError:
                raise
            except Exception:
                # A failed scheduled callback must not permanently stop its loop.
                continue
