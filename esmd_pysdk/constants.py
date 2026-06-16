from __future__ import annotations

from enum import IntEnum


class DelayMode(IntEnum):
    IGNORE_DELAY = 0
    BASE_SERVER = 1
    TIME_DELAY = 2


class ScheduleMode(IntEnum):
    SERVER_TIME = 0
    DELAY_TIME = 1
    PUNCTUAL = 2


class RetryMode(IntEnum):
    RETRY_NONE = -1
    RETRY_BACKGROUND = 0
    RETRY_ONCE = 1
    RETRY_FOREVER = 2


class PeerBalance(IntEnum):
    MERGE_PRIORITY = 0
    LOAD_BALANCE = 1


RETRY_INTERVAL_SEC = 0.5

VERSION_V1_2_0 = "1.2.0"
VERSION_V1_3_0 = "1.3.0"


class MessageType(IntEnum):
    HEARTBEAT = 1
    CLUSTER = 10
    LOGIN = 20
    PUSH = 23
    POP = 24
    DUMPS = 25
    ACK = 26
    ONCALL = 35
    MATRIX = 36
    PARTITION = 30
    SUBSCRIBE = 43
    QUERY = 45
    DELETE = 46
    EXIT = 999


__ESMD_COMPRESS_TYPE__ = "__ESMD_COMPRESS_TYPE__"
