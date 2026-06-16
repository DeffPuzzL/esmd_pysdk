from __future__ import annotations

from typing import Optional, Tuple

from .client import new_client
from .config import Config
from .consumer import Consumer
from .errors import Error
from .producer import AsyncProducer, Producer


async def new_producer(raw_url: str, conf: Optional[Config] = None) -> Tuple[Optional[Producer], Optional[Error]]:
    client, err = await new_client(raw_url, conf)
    if err:
        return None, err
    return Producer(client), None


async def new_async_producer(
    raw_url: str, conf: Optional[Config] = None
) -> Tuple[Optional[AsyncProducer], Optional[Error]]:
    client, err = await new_client(raw_url, conf)
    if err:
        return None, err
    return AsyncProducer(client), None


async def new_consumer(raw_url: str, conf: Optional[Config] = None) -> Tuple[Optional[Consumer], Optional[Error]]:
    client, err = await new_client(raw_url, conf)
    if err:
        return None, err
    return Consumer(client), None
