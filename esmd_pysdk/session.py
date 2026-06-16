from __future__ import annotations

import asyncio
import json
from typing import Optional, Tuple

from .compress import new_compress
from .constants import MessageType
from .errors import Error, ErrMessageTooLarge, ErrNoDataFound, ErrSessionClosed, new_error
from .packet import decode_header, make_bytes, write_all
from .protocol import Protocol, Response
from .utils import md5sum


class Session:
    def __init__(self, part, version: str):
        self.part = part
        self.version = version
        self.sid = ""
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None

    async def connect(self) -> Optional[Error]:
        if self.writer:
            await self.close()
        try:
            host, port = self.part.endpoint.address.split(":")
            self.reader, self.writer = await asyncio.wait_for(
                asyncio.open_connection(host, int(port)),
                timeout=self.part.conf.connect_timeout,
            )
        except Exception as exc:
            return new_error(exc, True)
        return await self.login()

    async def close(self) -> None:
        if self.writer:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass
        self.writer = None
        self.reader = None

    async def login(self) -> Optional[Error]:
        ep = self.part.endpoint
        req = self.part.conf.new_protocol(self.version)
        req.scheme = ep.scheme
        req.user = ep.username
        req.limit = self.part.conf.max_unack_size
        req.passwd = md5sum(ep.password)
        resp, err = await self.request(MessageType.LOGIN, req)
        if err or resp is None:
            await self.close()
            return err
        self.sid = resp.block.decode("utf-8")
        return None

    async def request(self, mid: int, req: Protocol) -> Tuple[Optional[Response], Optional[Error]]:
        if not self.reader or not self.writer:
            return None, new_error(ErrSessionClosed, True)
        req.sid = req.sid or self.sid
        payload = make_bytes(mid, req.to_dict())
        if self.part.conf.max_msg_bytes > 0 and len(payload) > self.part.conf.max_msg_bytes:
            return None, new_error(ErrMessageTooLarge)
        err = await write_all(self.writer, payload, timeout=self.part.conf.write_timeout)
        if err:
            return None, err
        return await self.read_response()

    async def _read_exact(self, size: int, timeout: float) -> Tuple[Optional[bytes], Optional[Error]]:
        if not self.reader:
            return None, new_error(ErrSessionClosed, True)
        try:
            data = await asyncio.wait_for(self.reader.readexactly(size), timeout=timeout)
            if len(data) != size:
                return None, new_error(ErrSessionClosed, True)
            return data, None
        except Exception as exc:
            return None, new_error(exc, True)

    async def read_response(self) -> Tuple[Optional[Response], Optional[Error]]:
        if not self.reader:
            return None, new_error(ErrSessionClosed, True)
        data, err = await self.read_json()
        if err:
            return None, err
        resp = Response.from_dict(data or {})
        if resp.code == 100:
            return None, new_error(ErrNoDataFound)
        if resp.code != 0:
            return None, new_error(Exception(resp.desc))
        return resp, None

    async def read_json(self) -> Tuple[Optional[dict], Optional[Error]]:
        header, err = await self._read_exact(8, self.part.conf.read_timeout)
        if err:
            return None, err
        head = decode_header(header)
        body, err = await self._read_exact(head.size, self.part.conf.read_timeout)
        if err:
            return None, err
        if head.zip_type:
            comp = new_compress(head.zip_type)
            if comp:
                body = comp.decompress(body)
        try:
            return json.loads(body.decode("utf-8")), None
        except Exception as exc:
            return None, new_error(exc)

    async def read_only(self) -> Tuple[Optional[Response], Optional[Error]]:
        return await self.read_response()
