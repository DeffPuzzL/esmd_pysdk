from __future__ import annotations

import base64
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from .constants import VERSION_V1_2_0


@dataclass
class Protocol:
    mid: int = 0
    sid: str = ""
    cid: str = ""
    version: str = ""
    topic: str = ""
    scheme: str = ""
    user: str = ""
    passwd: str = ""
    schedule: int = 0
    consume_group: str = ""
    cond: Optional[Dict[str, Any]] = None
    msg_no: str = ""
    delay: int = 0
    smooth: bool = False
    max_load: int = 1
    is_ack: bool = False
    limit: int = 0
    event_msg: Optional[Dict[str, Any]] = None

    def set_claim(self, claim) -> None:
        self.cond = claim.filter
        self.consume_group = claim.consume_group
        self.max_load = claim.max_load
        if claim.delay == 0:
            self.delay = 0
            return
        if self.version == VERSION_V1_2_0:
            self.delay = int(claim.delay / 1000)
        else:
            self.delay = int(claim.delay)

    def set_roll_delay(self, delay_ms: int) -> None:
        if self.version == VERSION_V1_2_0:
            self.delay = int(delay_ms / 1000) if delay_ms > 0 else 0
        else:
            self.delay = int(delay_ms)

    def set_schedule(self, schedule: int) -> int:
        if self.version == VERSION_V1_2_0:
            if schedule <= 0:
                self.schedule = 0
                return 0
            self.schedule = int(schedule / 1000)
        else:
            self.schedule = int(schedule)
        return self.schedule

    def to_dict(self) -> Dict[str, Any]:
        data = {
            "session_id": self.sid or None,
            "client_id": self.cid or None,
            "version": self.version,
            "topic": self.topic or None,
            "scheme": self.scheme or None,
            "user": self.user or None,
            "passwd": self.passwd or None,
            "schedule": self.schedule or None,
            "consume_group": self.consume_group or None,
            "group_cond": self.cond or None,
            "msg_no": self.msg_no or None,
            "delay_second": self.delay or None,
            "smooth": self.smooth or None,
            "max_load": self.max_load or None,
            "is_ack": self.is_ack or None,
            "limit": self.limit or None,
            "event_msg": self.event_msg or None,
        }
        return {k: v for k, v in data.items() if v is not None}


@dataclass
class Response:
    code: int = 0
    desc: str = ""
    block: bytes = b""
    messages: Optional[Dict[str, Any]] = None

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> "Response":
        block = data.get("block") or b""
        if isinstance(block, str):
            try:
                block = base64.b64decode(block)
            except Exception:
                block = block.encode("utf-8")
        return Response(
            code=data.get("code", 0),
            desc=data.get("desc", ""),
            block=block,
            messages=data,
        )
