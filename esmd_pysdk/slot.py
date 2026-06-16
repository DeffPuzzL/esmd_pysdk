from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

from .errors import ErrHashSlotIsFull, Error, new_error
from .partition import Partition


class PeerSlot:
    def __init__(self, conf):
        self.conf = conf
        self.nodes = 0
        self.node_part: Dict[str, Partition] = {}
        self.slot_part: Dict[int, Partition] = {}
        self.node_list: List[Partition] = []
        self.lock = asyncio.Lock()
        self.cluster_event = asyncio.Event()

    async def initial(self, parts: List[Partition]) -> Optional[Error]:
        for part in parts:
            err = await self.insert(part)
            if err:
                return err
        self.node_list = list(self.node_part.values())
        self.slot_alloc(self.node_list, self.conf.get_node_slot())
        return None

    async def insert(self, node: Partition) -> Optional[Error]:
        async with self.lock:
            if self.conf.get_node_slot() <= self.nodes:
                return new_error(ErrHashSlotIsFull)
            if node.address in self.node_part:
                return None
            node.conf = self.conf
            err = await node.connect()
            if err:
                return err
            self.node_part[node.address] = node
            self.nodes += 1
            self.slot_alloc(list(self.node_part.values()), self.conf.get_node_slot())
        asyncio.create_task(node.retry_background())
        return None

    def slot_alloc(self, part_list: List[Partition], slot_num: int) -> None:
        self.slot_part.clear()
        if not part_list:
            return
        part_list = sorted(part_list, key=lambda p: p.no)
        slots = list(range(slot_num))
        chunks = segment(slots, len(part_list))
        for idx, chunk in enumerate(chunks):
            if idx >= len(part_list):
                break
            for slot in chunk:
                self.slot_part[slot] = part_list[idx]

    def get_partition(self, slot: int) -> Optional[Partition]:
        return self.slot_part.get(slot)

    def get_node_list(self) -> List[Partition]:
        return list(self.node_part.values())

    def choose(self, idx: int) -> Optional[Partition]:
        if not self.node_list:
            return None
        pos = idx % len(self.node_list)
        return self.node_list[pos]

    def rebalance(self, parts: List[Partition]) -> None:
        self.node_part = {p.address: p for p in parts}
        self.node_list = list(self.node_part.values())
        self.nodes = len(self.node_list)
        self.slot_alloc(self.node_list, self.conf.get_node_slot())
        self.cluster_event.set()
        self.cluster_event.clear()

    def remove(self, part: Partition) -> None:
        if part.address in self.node_part:
            self.node_part.pop(part.address, None)
            self.node_list = list(self.node_part.values())
            self.nodes = len(self.node_list)
            self.slot_alloc(self.node_list, self.conf.get_node_slot())


def segment(arr: List[int], shard: int) -> List[List[int]]:
    if shard <= 0 or not arr:
        return []
    m = len(arr)
    if shard > m:
        shard = m
    pos = 0
    avg = m // shard
    rem = m % shard
    out: List[List[int]] = []
    for i in range(shard):
        size = avg + (1 if i < rem else 0)
        out.append(arr[pos : pos + size])
        pos += size
    return out
