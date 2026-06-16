from __future__ import annotations

import asyncio

from .errors import ErrNoDataFound, new_error
from .partition import Partition
from .utils import hash_cond


class Consumer:
    def __init__(self, client):
        self.client = client

    async def kso_pull(self, topic: str, claim):
        nodes = self.client.get_partitions()
        if not nodes:
            return None, new_error(ErrNoDataFound)
        start = claim.best_pos % len(nodes)
        for i in range(len(nodes)):
            pos = (start + i) % len(nodes)
            part = nodes[pos]
            msg, err = await part.pull(topic, claim)
            if err:
                if err.is_(ErrNoDataFound):
                    claim.best_pos = (pos + 1) % len(nodes)
                    continue
                return None, err
            return msg, None
        return None, new_error(ErrNoDataFound)

    async def kso_pop(self, claim) -> Optional[Error]:
        return await self._data_fetch(claim, subscribe=False)

    async def kso_subscribe(self, claim) -> Optional[Error]:
        return await self._data_fetch(claim, subscribe=True)

    async def _data_fetch(self, claim, subscribe: bool) -> Optional[Error]:
        if not claim.topics:
            return new_error(Exception("topic is empty"))
        if not claim.handle:
            return new_error(Exception("message handler not define"))

        async def consume_loop():
            await claim.handle(claim.msg)

        handler_task = asyncio.create_task(consume_loop())
        tasks = []
        for topic in claim.topics:
            for part in self.client.get_partitions():
                if subscribe:
                    tasks.append(asyncio.create_task(part.subscribe(topic, claim)))
                else:
                    tasks.append(asyncio.create_task(part.consume(topic, claim)))
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
        handler_task.cancel()
        for task in done:
            if task.exception():
                return new_error(task.exception())
        return None

    def kso_get_partitions(self):
        return self.client.get_partitions()

    def keep_retry(self, duration_sec: float | None = None) -> None:
        self.client.keep_retry(duration_sec)

    async def close(self) -> None:
        await self.client.close()

    def kso_get_partition(self, cond) -> Partition:
        slot = hash_cond(cond) & self.client.conf.node_slot
        part = self.client.get_partition(slot)
        if not part:
            raise ErrNoDataFound
        return part

    async def kso_query(self, topic: str, claim):
        part = self.kso_get_partition(claim.filter)
        return await part.query(topic, claim)

    async def kso_delete(self, topic: str, claim):
        part = self.kso_get_partition(claim.filter)
        return await part.delete(topic, claim)

    async def kso_matrix(self, topic: str, claim):
        part = self.kso_get_partition(claim.filter)
        return await part.matrix(topic, claim)
