from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .constants import (
    __ESMD_COMPRESS_TYPE__,
    DelayMode,
    MessageType,
    ScheduleMode,
    VERSION_V1_2_0,
)
from .compress import new_compress
from .errors import ErrInvalidTopicName, Error, new_error
from .utils import data_rand, hash_cond, unix_milli


@dataclass
class Meta:
    milli_time: int = 0
    serial: int = 0

    def get_row_id(self) -> int:
        return (self.milli_time << 20) | (self.serial & 0xFFFFF)

    def get_time(self) -> time.struct_time:
        return time.localtime(self.milli_time / 1000)


@dataclass
class ProducerMessage:
    topic: str
    data: bytes = b""
    index: Optional[Dict[str, Any]] = None
    header: Optional[Dict[str, Any]] = None
    locate: int = 0
    frame: Optional[List[int]] = None
    schedule: int = 0
    comp_type: int = 0
    comp_level: int = 0

    def set_frame(self, matrix: List[int]) -> None:
        self.frame = matrix

    def set_bucket(self, bucket: int) -> None:
        self.locate = bucket

    def set_token(self, bucket: int) -> None:
        if bucket == 0:
            raise ValueError("token is required")
        self.locate = bucket

    def add_header(self, key: str, value: Any) -> None:
        if key == __ESMD_COMPRESS_TYPE__:
            raise ValueError(f"key `{key}` not allow")
        self._add_header(key, value)

    def _add_header(self, key: str, value: Any) -> None:
        if self.header is None:
            self.header = {}
        self.header[key] = value

    def get_header(self, key: str) -> Any:
        if not self.header:
            return None
        return self.header.get(key)

    def del_header(self, key: str) -> None:
        if self.header:
            self.header.pop(key, None)

    def set_compress(self, compress_type: int, level: int) -> None:
        if compress_type <= 0 or level < 0:
            return
        self.comp_type = compress_type
        self.comp_level = level

    def set_schedule(self, mode: ScheduleMode, schedule_ms: Optional[int] = None) -> None:
        if mode == ScheduleMode.SERVER_TIME:
            self.schedule = 0
        elif mode == ScheduleMode.DELAY_TIME:
            if schedule_ms is None or schedule_ms <= 1:
                raise ValueError("schedule value > 1ms required")
            self.schedule = -int(schedule_ms)
        elif mode == ScheduleMode.PUNCTUAL:
            now = unix_milli()
            if schedule_ms is None or schedule_ms < now:
                raise ValueError(f"schedule value >= {now} required")
            self.schedule = int(schedule_ms)

    def data_hash(self) -> int:
        if not self.index:
            return data_rand()
        try:
            return hash_cond(self.index)
        except Exception:
            return random.getrandbits(64)


@dataclass
class ConsumerMessage(ProducerMessage):
    no_data: bool = False
    meta: Meta = field(default_factory=Meta)

    def get_index(self) -> Optional[Dict[str, Any]]:
        return self.index

    def get_meta(self) -> Meta:
        return self.meta


@dataclass
class Messages:
    sid: str = ""
    topic: str = ""
    val_index: int = 0
    load: int = 0
    rows: int = 0
    msg_no: str = ""
    partition: int = 0
    matrix: Optional[List[int]] = None
    msg: List[ConsumerMessage] = field(default_factory=list)
    part: Any = None

    def get_earliest(self) -> float:
        return self.val_index / 1000.0

    def get_newest(self) -> Optional[ConsumerMessage]:
        if not self.msg:
            return None
        return self.msg[0]

    def decode(self) -> Optional[Error]:
        for unit in self.msg:
            if not unit.data:
                continue
            header_val = unit.get_header(__ESMD_COMPRESS_TYPE__)
            if header_val is None:
                continue
            try:
                comp = new_compress(int(header_val))
            except Exception:
                comp = None
            if comp:
                try:
                    unit.data = comp.decompress(unit.data)
                    unit.del_header(__ESMD_COMPRESS_TYPE__)
                except Exception as exc:
                    return new_error(exc)
        self.msg.sort(key=lambda x: x.meta.serial, reverse=True)
        return None

    async def kso_dumps(self) -> Optional[Error]:
        if self.rows == len(self.msg):
            return None
        if not self.msg_no:
            return new_error(ValueError("message invalid"))
        req = self.part.conf.new_protocol(self.part.get_version())
        req.sid = self.sid
        req.msg_no = self.msg_no
        msg, err = await self.part.request(MessageType.DUMPS, req)
        if err or msg is None:
            return err
        self.rows = len(msg.msg)
        self.msg = msg.msg
        return None

    async def ack(self, ok: bool = True) -> Optional[Error]:
        if not self.msg_no:
            return new_error(ValueError("invalid message"))
        req = self.part.conf.new_protocol(self.part.get_version())
        req.sid = self.sid
        req.msg_no = self.msg_no
        req.is_ack = ok
        _, err = await self.part.request(MessageType.ACK, req, background=True)
        return err

    async def roll_delay(self, delay_ms: int) -> Optional[Error]:
        if not self.msg_no or not self.msg:
            return new_error(ValueError("invalid message"))
        req = self.part.conf.new_protocol(self.part.get_version())
        req.sid = self.sid
        req.msg_no = self.msg_no
        if not req.is_ack:
            req.set_roll_delay(delay_ms)
        _, err = await self.part.request(MessageType.ONCALL, req, background=True)
        return err


def new_producer_message(topic: str, data: Optional[bytes] = None) -> ProducerMessage:
    return ProducerMessage(topic=topic, data=data or b"")


def validate_topic(topic: str) -> Optional[Error]:
    if not topic:
        return new_error(ErrInvalidTopicName)
    return None


def consumer_message_from_dict(data: Dict[str, Any]) -> ConsumerMessage:
    meta = data.get("meta") or {}
    payload = data.get("data") or b""
    if isinstance(payload, str):
        try:
            import base64

            payload = base64.b64decode(payload)
        except Exception:
            payload = payload.encode("utf-8")
    msg = ConsumerMessage(
        topic=data.get("topic", ""),
        data=payload,
        index=data.get("index"),
        header=data.get("header"),
        locate=data.get("locate") or 0,
        frame=data.get("frame"),
        schedule=data.get("schedule") or 0,
        comp_type=0,
        comp_level=0,
        no_data=data.get("no_data") or False,
        meta=Meta(milli_time=meta.get("mtime", 0), serial=meta.get("serial", 0)),
    )
    return msg


def producer_message_to_dict(msg: ProducerMessage) -> Dict[str, Any]:
    payload = msg.data
    if isinstance(payload, (bytes, bytearray)):
        import base64

        payload = base64.b64encode(payload).decode("utf-8")
    data = {
        "schedule": msg.schedule,
        "index": msg.index,
        "header": msg.header,
        "locate": msg.locate,
        "frame": msg.frame,
        "data": payload,
    }
    return {k: v for k, v in data.items() if v is not None}
