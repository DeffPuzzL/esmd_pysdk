from __future__ import annotations

import asyncio
import time


class AsyncLimiter:
    def __init__(self, interval: float, size: int) -> None:
        self._interval = max(interval, 0.05)
        self._size = max(size, 1)
        self._tokens = self._size
        self._lock = asyncio.Lock()
        self._cond = asyncio.Condition(self._lock)
        self._task = asyncio.create_task(self._reset_loop())

    async def _reset_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self._interval)
                async with self._lock:
                    self._tokens = self._size
                    self._cond.notify_all()
        except asyncio.CancelledError:
            return

    async def wait(self) -> None:
        async with self._lock:
            while self._tokens <= 0:
                await self._cond.wait()
            self._tokens -= 1

    def close(self) -> None:
        if self._task:
            self._task.cancel()
