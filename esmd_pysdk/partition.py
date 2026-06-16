from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .constants import MessageType, RetryMode
from .errors import ErrNoDataFound, Error, new_error
from .message import Messages, consumer_message_from_dict
from .protocol import Protocol, Response
from .session import Session


@dataclass
class Partition:
    endpoint: Any
    address: str
    no: int
    master: bool = False
    stat: int = 0
    conf: Any = None
    sessions: asyncio.Queue = field(default_factory=asyncio.Queue)
    cur_pool: int = 0
    retry_cmd: asyncio.Queue = field(default_factory=asyncio.Queue)
    ctx: Optional[asyncio.Event] = None

    def get_version(self) -> str:
        return self.endpoint.version if self.endpoint else ""

    async def connect(self) -> Optional[Error]:
        if self.cur_pool >= self.conf.session_pool:
            return None
        tasks = []
        for _ in range(self.conf.session_pool):
            tasks.append(self._new_session())
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for res in results:
            if isinstance(res, Error):
                return res
        return None

    async def _new_session(self) -> Optional[Error]:
        sess = Session(self, self.get_version())
        err = await sess.connect()
        if err:
            return err
        await self.sessions.put(sess)
        self.cur_pool += 1
        return None

    async def get(self) -> Tuple[Optional[Session], Optional[Error]]:
        timeout = self.conf.expect_time or 10
        try:
            sess = await asyncio.wait_for(self.sessions.get(), timeout=timeout)
            return sess, None
        except asyncio.TimeoutError:
            if self.cur_pool < self.conf.max_pool_size:
                err = await self._new_session()
                if err:
                    return None, err
                sess = await self.sessions.get()
                return sess, None
            return None, new_error(Exception("no more connections"))

    async def release(self, sess: Session) -> None:
        if not sess:
            return
        if self.sessions.qsize() >= self.conf.max_pool_size:
            await sess.close()
            self.cur_pool -= 1
            return
        await self.sessions.put(sess)

    async def request(
        self, mid: int, req: Protocol, background: bool = False
    ) -> Tuple[Optional[Messages], Optional[Error]]:
        if not req.version:
            req.version = self.get_version()
        sess, err = await self.get()
        if err:
            return None, err
        try:
            resp, err = await sess.request(mid, req)
            if err:
                if background:
                    await self.retry_cmd.put((mid, req))
                return None, err
            if resp is None:
                return None, new_error(ErrNoDataFound)
            return await self._build_messages(resp, sess), None
        finally:
            await self.release(sess)

    async def _build_messages(self, resp, sess: Session) -> Messages:
        data: Dict[str, Any] = resp.messages or {}
        msg = Messages(
            sid=sess.sid,
            topic=data.get("topic", ""),
            val_index=data.get("valindex", 0),
            load=data.get("load", 0),
            rows=data.get("rows", 0),
            msg_no=data.get("msg_no", ""),
            partition=self.no,
            matrix=data.get("matrix"),
            msg=[],
            part=self,
        )
        if msg.load > 0:
            for _ in range(msg.load):
                unit, err = await sess.read_json()
                if err:
                    break
                if unit.get("no_data"):
                    break
                msg.msg.append(consumer_message_from_dict(unit))
        await self._decode(msg)
        return msg

    async def _decode(self, msg: Messages) -> None:
        msg.decode()

    async def retry_background(self) -> None:
        while True:
            mid, req = await self.retry_cmd.get()
            await self.request(mid, req)

    async def pull(self, topic: str, claim) -> Tuple[Optional[Messages], Optional[Error]]:
        req = self.conf.new_protocol(self.get_version())
        req.topic = topic
        req.delay = claim.delay
        req.cond = claim.filter
        req.max_load = claim.max_load
        req.consume_group = claim.consume_group
        req.is_ack = self.conf.auto_commit
        return await self.request(MessageType.POP, req)

    async def query(self, topic: str, claim) -> Tuple[Optional[Messages], Optional[Error]]:
        req = self.conf.new_protocol(self.get_version())
        req.topic = topic
        req.cond = claim.filter
        req.max_load = claim.max_load
        req.consume_group = claim.consume_group
        return await self.request(MessageType.QUERY, req)

    async def matrix(self, topic: str, claim) -> Tuple[Optional[List[int]], Optional[Error]]:
        req = self.conf.new_protocol(self.get_version())
        req.topic = topic
        req.cond = claim.filter
        req.max_load = claim.max_load
        req.consume_group = claim.consume_group
        msg, err = await self.request(MessageType.MATRIX, req)
        if err:
            return None, err
        return msg.matrix if msg else None, None

    async def delete(self, topic: str, claim) -> Tuple[int, Optional[Error]]:
        req = self.conf.new_protocol(self.get_version())
        req.topic = topic
        req.cond = claim.filter
        req.consume_group = claim.consume_group
        msg, err = await self.request(MessageType.DELETE, req)
        if err:
            return 0, err
        return int(msg.rows if msg else 0), None

    async def subscribe(self, topic: str, claim) -> Optional[Error]:
        req = self.conf.new_protocol(self.get_version())
        req.is_ack = self.conf.auto_commit
        req.topic = topic
        req.set_claim(claim)
        sess, err = await self.get()
        if err:
            return err
        try:
            _, err = await sess.request(MessageType.SUBSCRIBE, req)
            if err:
                return err
            while True:
                data, err = await sess.read_json()
                if err:
                    return err
                resp = Response.from_dict(data or {})
                if resp.code != 0:
                    continue
                msg = await self._build_messages(resp, sess)
                await claim.add_message(msg)
        finally:
            await self.release(sess)

    async def consume(self, topic: str, claim) -> Optional[Error]:
        req = self.conf.new_protocol(self.get_version())
        req.is_ack = self.conf.auto_commit
        req.topic = topic
        req.set_claim(claim)
        while True:
            sess, err = await self.get()
            if err:
                return err
            try:
                resp, err = await sess.request(MessageType.POP, req)
                if err:
                    if err.is_(ErrNoDataFound):
                        continue
                    return err
                msg = await self._build_messages(resp, sess)
                await claim.add_message(msg)
            finally:
                await self.release(sess)
