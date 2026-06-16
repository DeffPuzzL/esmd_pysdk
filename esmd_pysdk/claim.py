from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional

from .constants import DelayMode
from .limiter import AsyncLimiter


ConsumeHandler = Callable[[asyncio.Queue], Awaitable[None]]


@dataclass
class Claim:
    topics: List[str]
    handle: Optional[ConsumeHandler] = None
    delay: int = 0
    filter: Optional[Dict[str, Any]] = None
    consume_group: str = ""
    max_load: int = 1
    cid: str = field(default_factory=lambda: uuid.uuid4().hex)
    msg: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=20000))
    token_bucket: Optional[AsyncLimiter] = None
    best_pos: int = 0

    def set_max_load(self, max_load: int) -> None:
        self.max_load = max_load

    def ignore_data(self) -> None:
        self.max_load = 0

    def set_pop_limiter(self, size: int) -> None:
        self.token_bucket = AsyncLimiter(1.0, size)

    def set_custom_limiter(self, limiter: AsyncLimiter) -> None:
        self.token_bucket = limiter

    def set_delay(self, mode: DelayMode, delay_ms: Optional[int] = None) -> None:
        if mode == DelayMode.IGNORE_DELAY:
            self.delay = -1
        elif mode == DelayMode.BASE_SERVER:
            self.delay = 0
        elif mode == DelayMode.TIME_DELAY:
            if delay_ms is None or delay_ms <= 1:
                raise ValueError("time value > 1ms required")
            self.delay = int(delay_ms)

    def try_filter(self, filter_data: Dict[str, Any]) -> None:
        self.filter = filter_data

    def set_consume_group(self, group: str) -> None:
        self.consume_group = group

    async def add_message(self, msg) -> None:
        if self.token_bucket:
            await self.token_bucket.wait()
        await self.msg.put(msg)


def new_claim(topics: List[str], handle: Optional[ConsumeHandler]) -> Claim:
    return Claim(topics=topics, handle=handle)


def new_opinion() -> Claim:
    return Claim(topics=[], max_load=1)
