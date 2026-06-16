from __future__ import annotations

import hashlib
import json
import random
import time
from typing import Any, Dict


FNV_64_OFFSET = 14695981039346656037
FNV_64_PRIME = 1099511628211


def json_dumps(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def fnv1_64(data: bytes) -> int:
    h = FNV_64_OFFSET
    for b in data:
        h = (h * FNV_64_PRIME) & 0xFFFFFFFFFFFFFFFF
        h ^= b
    return h


def hash_cond(cond: Dict[str, Any]) -> int:
    if cond is None:
        raise ValueError("cond is nil")
    payload = json_dumps(cond).encode("utf-8")
    return fnv1_64(payload)


def data_rand() -> int:
    return random.getrandbits(64)


def md5sum(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def unix_milli() -> int:
    return int(time.time() * 1000)
