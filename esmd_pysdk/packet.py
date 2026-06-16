from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Any, Tuple

from .errors import ErrReadSizeNotMatch, Error, new_error
from .utils import json_dumps


HEADER_SIZE = 8


@dataclass
class PacketHeader:
    zip_type: int
    mid: int
    size: int


def encode_header(zip_type: int, mid: int, size: int) -> bytes:
    head = ((zip_type & 0xF) << 60) | ((mid & 0xFFFFF) << 40) | (size & 0xFFFFFFFFFF)
    return struct.pack(">Q", head)


def decode_header(data: bytes) -> PacketHeader:
    (head,) = struct.unpack(">Q", data)
    zip_type = (head >> 60) & 0xF
    mid = (head >> 40) & 0xFFFFF
    size = head & 0xFFFFFFFFFF
    return PacketHeader(zip_type=zip_type, mid=mid, size=size)


def make_bytes(mid: int, obj: Any) -> bytes:
    payload = json_dumps(obj).encode("utf-8")
    return encode_header(0, mid, len(payload)) + payload


async def read_exactly(reader, size: int) -> Tuple[bytes, Error | None]:
    try:
        data = await reader.readexactly(size)
        if len(data) != size:
            return b"", new_error(ErrReadSizeNotMatch, True)
        return data, None
    except Exception as exc:
        return b"", new_error(exc, True)


async def write_all(writer, data: bytes, timeout: float | None = None) -> Error | None:
    try:
        writer.write(data)
        if timeout:
            import asyncio

            await asyncio.wait_for(writer.drain(), timeout=timeout)
        else:
            await writer.drain()
        return None
    except Exception as exc:
        return new_error(exc, True)
