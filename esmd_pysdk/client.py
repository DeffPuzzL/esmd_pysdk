from __future__ import annotations

import asyncio
import json
from typing import List, Optional, Tuple

from .cluster import partitions_from_cluster, watch_cluster
from .config import Config, Endpoint
from .constants import MessageType, VERSION_V1_2_0
from .errors import Error, new_error
from .partition import Partition
from .session import Session
from .slot import PeerSlot


class Client:
    def __init__(self, conf: Config, slot: PeerSlot):
        self.conf = conf
        self.slot = slot
        self.closed = False
        self.stop_event = asyncio.Event()
        self._watch_tasks: List[asyncio.Task] = []

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.stop_event.set()
        for task in self._watch_tasks:
            task.cancel()
        if self._watch_tasks:
            await asyncio.gather(*self._watch_tasks, return_exceptions=True)
        for part in self.slot.get_node_list():
            while not part.sessions.empty():
                sess = await part.sessions.get()
                await sess.close()

    def keep_retry(self, duration_sec: Optional[float] = None) -> None:
        if duration_sec is None or duration_sec <= 0:
            self.conf.retry_times = -1
            return
        interval = int(duration_sec / 0.5)
        self.conf.retry_times = interval if duration_sec % 0.5 == 0 else interval + 1

    def get_partition(self, slot: int) -> Optional[Partition]:
        return self.slot.get_partition(slot)

    def get_partitions(self) -> List[Partition]:
        return self.slot.get_node_list()


async def new_client(raw_url: str, conf: Optional[Config] = None) -> Tuple[Optional[Client], Optional[Error]]:
    conf = conf or Config()
    conf.fix_config()
    endpoints = []
    for raw in raw_url.split(","):
        endpoints.append(conf.parse_url(raw.strip()))
    parts, err = await get_part_list(endpoints, conf)
    if err:
        return None, err
    if not parts:
        return None, new_error(Exception("no partitions available"))
    slot = PeerSlot(conf)
    err = await slot.initial(parts)
    if err:
        return None, err
    client = Client(conf, slot)
    for part in parts:
        task = asyncio.create_task(
            watch_cluster(part, slot.rebalance, stop_event=client.stop_event)
        )
        client._watch_tasks.append(task)
    return client, None


async def get_part_list(
    endpoints: List[Endpoint], conf: Config
) -> Tuple[List[Partition], Optional[Error]]:
    for ep in endpoints:
        part = Partition(endpoint=ep, address=ep.address, no=0, conf=conf)
        sess = Session(part, ep.version)
        err = await sess.connect()
        if err:
            await sess.close()
            continue
        req = conf.new_protocol(ep.version)
        resp, err = await sess.request(MessageType.PARTITION, req)
        await sess.close()
        if err or resp is None:
            continue
        try:
            block = resp.block
            if ep.version == VERSION_V1_2_0:
                data = json.loads(block)
            else:
                data = json.loads(block)
            parts = partitions_from_cluster(data, ep.version, conf, fallback_endpoint=ep)
            if parts:
                return parts, None
        except Exception as exc:
            return [], new_error(exc)
    return [], new_error(Exception("no partitions available"))
