from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from urllib.parse import urlparse, parse_qs

from .constants import VERSION_V1_3_0


LoggerFn = Callable[[str], Any]


@dataclass
class Endpoint:
    address: str
    scheme: str
    username: str
    password: str
    version: str


@dataclass
class Config:
    version: str = ""
    retry_ping: int = 3
    max_msg_bytes: int = 0
    auto_commit: bool = False
    retry_times: int = 3
    node_slot: int = (1 << 14) - 1
    max_unack_size: int = -1
    interval_time: float = 0.1
    session_pool: int = 10
    max_pool_size: int = 10
    expect_time: int = 0
    pool_cost: int = 0
    client_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    logger: Optional[LoggerFn] = None
    input_size: int = 20000
    connect_timeout: float = 30.0
    read_timeout: float = 30.0
    write_timeout: float = 30.0

    def set_max_unack_size(self, size: int) -> None:
        self.max_unack_size = size

    def set_pool_wait(self, timeout: int) -> None:
        self.expect_time = timeout

    def set_pool_cost_threshold(self, cost: float) -> None:
        self.pool_cost = int(cost * 1000)

    def get_node_slot(self) -> int:
        return self.node_slot + 1

    def set_node_slot(self, slot: int) -> None:
        if slot <= 0:
            raise ValueError("hash slot must be greater than 0")
        self.node_slot = slot - 1

    def set_logger(self, logger: LoggerFn) -> None:
        self.logger = logger

    def log(self, message: str, *args: Any) -> None:
        if not self.logger:
            return
        text = message % args if args else message
        try:
            self.logger(text)
        except TypeError:
            # logger might be logging.Logger.info compatible
            try:
                self.logger.info(text)
            except Exception:
                pass

    def fix_config(self) -> None:
        if self.connect_timeout <= 0:
            self.connect_timeout = 30.0
        if self.read_timeout <= 0:
            self.read_timeout = 30.0
        if self.write_timeout <= 0:
            self.write_timeout = 30.0
        if self.node_slot <= 0:
            self.node_slot = (1 << 14) - 1
        if self.input_size <= 0:
            self.input_size = 20000
        if self.session_pool <= 0:
            self.session_pool = 10
        elif self.session_pool < 5:
            self.session_pool = 5
        if self.max_pool_size < self.session_pool:
            self.max_pool_size = self.session_pool
        if self.interval_time <= 0:
            self.interval_time = 0.1
        if not self.client_id:
            self.client_id = uuid.uuid4().hex
        if self.retry_ping < 3:
            self.retry_ping = 3

    def new_protocol(self, version: Optional[str] = None):
        from .protocol import Protocol

        return Protocol(version=version or "")

    def parse_url(self, raw_url: str) -> Endpoint:
        u = urlparse(raw_url)
        if not u.scheme or not u.hostname:
            raise ValueError(f"parse url:{raw_url} failure")
        username = u.username or ""
        password = u.password or ""
        address = f"{u.hostname}:{u.port}" if u.port else u.hostname
        version = parse_qs(u.query).get("version", [""])[0] or VERSION_V1_3_0
        self.version = version
        return Endpoint(
            address=address,
            scheme=u.scheme,
            username=username,
            password=password,
            version=version,
        )


def new_config() -> Config:
    return Config()
