from __future__ import annotations

import asyncio
from typing import Any, List, Optional

from .constants import MessageType, VERSION_V1_2_0
from .config import Endpoint
from .partition import Partition
from .session import Session


def _endpoint_from_node(node: dict, version: str, fallback: Optional[Endpoint]) -> Endpoint:
    ep = node.get("endpoint") or {}
    address = (ep.get("address") or node.get("address") or (fallback.address if fallback else "")).strip()
    scheme = (ep.get("scheme") or (fallback.scheme if fallback else "esmd")).strip()
    username = ep.get("username") or (fallback.username if fallback else "")
    password = ep.get("password") or (fallback.password if fallback else "")
    v = ep.get("version") or version or (fallback.version if fallback else "")
    return Endpoint(address=address, scheme=scheme, username=username, password=password, version=v)


def partitions_from_cluster(
    data: Any, version: str, conf, fallback_endpoint: Optional[Endpoint] = None
) -> List[Partition]:
    nodes = []
    if version == VERSION_V1_2_0:
        raw_nodes = data or []
    else:
        raw_nodes = (data or {}).get("nodes", [])
    for node in raw_nodes:
        endpoint = _endpoint_from_node(node, version, fallback_endpoint)
        if not endpoint.address:
            continue
        part = Partition(
            endpoint=endpoint,
            address=node.get("address") or endpoint.address,
            no=node.get("partition", 0),
            master=node.get("master", False),
            stat=node.get("stat", node.get("status", 0)),
            conf=conf,
        )
        nodes.append(part)
    return nodes


async def _sleep_or_stop(stop_event: Optional[asyncio.Event], seconds: float) -> None:
    if stop_event is None:
        await asyncio.sleep(seconds)
        return
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        return


async def watch_cluster(
    partition: Partition, rebalance_cb, stop_event: Optional[asyncio.Event] = None
) -> None:
    try:
        while stop_event is None or not stop_event.is_set():
            sess = Session(partition, partition.get_version())
            err = await sess.connect()
            if err:
                await _sleep_or_stop(stop_event, 1)
                continue

            try:
                req = partition.conf.new_protocol(partition.get_version())
                _, req_err = await sess.request(MessageType.CLUSTER, req)
                if req_err:
                    await _sleep_or_stop(stop_event, 1)
                    continue

                while stop_event is None or not stop_event.is_set():
                    data, err = await sess.read_json()
                    if err:
                        break
                    if not data or data.get("code") != 0:
                        continue
                    block = data.get("block")
                    try:
                        import base64

                        if isinstance(block, str):
                            block = base64.b64decode(block)
                    except Exception:
                        pass
                    try:
                        import json

                        decoded = (
                            json.loads(block)
                            if isinstance(block, (bytes, bytearray))
                            else block
                        )
                    except Exception:
                        decoded = block
                    parts = partitions_from_cluster(
                        decoded,
                        partition.get_version(),
                        partition.conf,
                        fallback_endpoint=partition.endpoint,
                    )
                    if parts:
                        rebalance_cb(parts)
            finally:
                await sess.close()

            await _sleep_or_stop(stop_event, 1)
    except asyncio.CancelledError:
        return
