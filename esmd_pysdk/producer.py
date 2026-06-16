from __future__ import annotations

import asyncio
from dataclasses import dataclass

from .compress import new_compress
from .constants import MessageType, __ESMD_COMPRESS_TYPE__
from .errors import Error, new_error
from .message import ProducerMessage, producer_message_to_dict, validate_topic


@dataclass
class ProducerError:
    err: Error
    msg: ProducerMessage


class Producer:
    def __init__(self, client):
        self.client = client

    async def kso_push(self, msg: ProducerMessage):
        err = validate_topic(msg.topic)
        if err:
            return None, err
        if msg.comp_type:
            comp = new_compress(msg.comp_type, msg.comp_level)
            if comp:
                msg.data = comp.compress(msg.data)
                msg._add_header(__ESMD_COMPRESS_TYPE__, comp.zip_type)
        req = self.client.conf.new_protocol(self.client.conf.version)
        req.topic = msg.topic
        req.event_msg = producer_message_to_dict(msg)
        hash_value = msg.data_hash() & self.client.conf.node_slot
        return await self._try_push(req, hash_value)

    async def _try_push(self, req, hash_value: int):
        while True:
            part = self.client.slot.get_partition(hash_value)
            if not part:
                return None, new_error(Exception("no partition available"))
            req.version = part.get_version()
            req.schedule = req.set_schedule(req.event_msg.get("schedule", 0))
            msg, err = await part.request(MessageType.PUSH, req)
            if err:
                if err.is_net():
                    self.client.slot.remove(part)
                    continue
                return msg, err
            return msg, None

    async def kso_get_partitions(self):
        return self.client.get_partitions()

    def keep_retry(self, duration_sec: float | None = None) -> None:
        self.client.keep_retry(duration_sec)

    async def close(self) -> None:
        await self.client.close()


class AsyncProducer(Producer):
    def __init__(self, client):
        super().__init__(client)
        self.input = asyncio.Queue(maxsize=client.conf.input_size)
        self.errors = asyncio.Queue(maxsize=client.conf.input_size)
        self._drain = 0
        self._workers = []
        for _ in range(client.conf.session_pool):
            self._workers.append(asyncio.create_task(self._worker()))

    async def _worker(self) -> None:
        while True:
            msg = await self.input.get()
            if msg is None:
                return
            _, err = await self.kso_push(msg)
            if err:
                try:
                    await self.errors.put(ProducerError(err=err, msg=msg))
                except asyncio.QueueFull:
                    self.client.conf.log(
                        "[DRIVERS] async producer Errors() channel full, drop error for topic:%s",
                        msg.topic,
                    )
            self._drain -= 1

    async def await_drain(self) -> None:
        while self._drain > 0 or not self.input.empty():
            await asyncio.sleep(0.1)

    async def kso_push(self, msg: ProducerMessage):
        self._drain += 1
        await self.input.put(msg)
        return None, None

    def kso_input(self) -> asyncio.Queue:
        return self.input

    def errors_queue(self) -> asyncio.Queue:
        return self.errors
