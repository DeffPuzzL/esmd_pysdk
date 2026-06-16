from __future__ import annotations

import gzip
import zlib
from dataclasses import dataclass
from typing import Optional

try:
    import lz4.frame as _lz4_frame
except Exception:  # pragma: no cover - optional dependency
    _lz4_frame = None


class CompressType:
    GZIP = 1
    ZLIB = 2
    LZ4 = 3


class CompressLevel:
    NORMAL = 0
    LEVEL1 = 1
    LEVEL2 = 2
    LEVEL3 = 3
    LEVEL4 = 4
    LEVEL5 = 5
    LEVEL6 = 6
    LEVEL7 = 7
    LEVEL8 = 8
    LEVEL9 = 9


@dataclass
class Compression:
    zip_type: int
    level: int

    def compress(self, data: bytes) -> bytes:
        if self.zip_type == CompressType.GZIP:
            return gzip.compress(data, compresslevel=self.level or 1)
        if self.zip_type == CompressType.ZLIB:
            return zlib.compress(data, level=self.level or 1)
        if self.zip_type == CompressType.LZ4:
            if _lz4_frame is None:
                raise RuntimeError("lz4 is not installed")
            return _lz4_frame.compress(data)
        return data

    def decompress(self, data: bytes) -> bytes:
        if self.zip_type == CompressType.GZIP:
            return gzip.decompress(data)
        if self.zip_type == CompressType.ZLIB:
            return zlib.decompress(data)
        if self.zip_type == CompressType.LZ4:
            if _lz4_frame is None:
                raise RuntimeError("lz4 is not installed")
            return _lz4_frame.decompress(data)
        return data


def new_compress(zip_type: int, level: Optional[int] = None) -> Optional[Compression]:
    if zip_type not in (CompressType.GZIP, CompressType.ZLIB, CompressType.LZ4):
        return None
    return Compression(zip_type=zip_type, level=level or 0)
