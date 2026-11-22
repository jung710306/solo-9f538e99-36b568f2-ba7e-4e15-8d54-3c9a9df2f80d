"""按需 gzip 的编码决策与流式压缩/解压。

决策规则（对应需求）：

* 取正文前 ``trial_bytes``（默认 16 KiB）试压；正文不超过该长度时取全包；
* 用与线上一致的 gzip 参数压缩该样本；
* 只有 ``原始字节 - 压缩字节 >= 原始字节 * min_saving_ratio``（默认至少省 1/8）
  才选择 ``gzip``，否则 ``identity`` 直传；
* 空正文恒为 ``identity``。

流式部分用 :mod:`zlib` 的 raw deflate 流套 gzip 头部/尾部（RFC 1952），
避免一次性压缩整条正文，支持边收边转。
"""

from __future__ import annotations

import struct
import zlib

IDENTITY = "identity"
GZIP = "gzip"

# RFC 1952 gzip 通用头：固定头 10 字节（magic/version/mtime/xfl/os），无扩展字段
_GZIP_HEADER = struct.pack("<BBBBIBB", 0x1F, 0x8B, 8, 0, 0, 0, 0xFF)
_GZIP_TAIL_SIZE = 8  # CRC32(4) + ISIZE(4)


def decide_encoding(
    prefix: bytes,
    *,
    level: int = 6,
    min_saving_ratio: float = 1 / 8,
) -> str:
    """根据试压样本返回 ``"gzip"`` 或 ``"identity"``。

    比较时按 gzip 线上真实开销（头部 + deflate 流 + 尾部）折算，
    用整数比较避免浮点误差。样本即完整小包时，结论就是整条正文的结论。
    """
    raw_len = len(prefix)
    if raw_len == 0:
        return IDENTITY
    compressor = zlib.compressobj(level, zlib.DEFLATED, -zlib.MAX_WBITS)
    deflated = compressor.compress(prefix) + compressor.flush()
    compressed_len = len(_GZIP_HEADER) + len(deflated) + _GZIP_TAIL_SIZE
    saving = raw_len - compressed_len
    # saving >= raw_len * ratio，即“至少省 1/8”
    if saving * 8 >= raw_len * round(min_saving_ratio * 8):
        return GZIP
    return IDENTITY


class GzipStreamWriter:
    """把原始字节流逐步转成 gzip 字节流（RFC 1952）。

    用法::

        writer = GzipStreamWriter()
        wire = writer.feed(chunk)      # 每次可能返回 0..N 字节
        wire += writer.finish()        # 收尾，返回尾部数据
    """

    def __init__(self, level: int = 6):
        self._compressor = zlib.compressobj(level, zlib.DEFLATED, -zlib.MAX_WBITS)
        self._crc = zlib.crc32(b"")
        self._size = 0
        self._header_sent = False
        self._finished = False

    def feed(self, chunk: bytes) -> bytes:
        if not chunk:
            return b""
        if self._finished:
            raise RuntimeError("gzip 流已经结束")
        self._crc = zlib.crc32(chunk, self._crc)
        self._size += len(chunk)
        deflated = self._compressor.compress(chunk)
        if not self._header_sent:
            self._header_sent = True
            return _GZIP_HEADER + deflated
        return deflated

    def finish(self) -> bytes:
        if self._finished:
            return b""
        self._finished = True
        tail = self._compressor.flush()
        # ISIZE 是原始长度对 2^32 取模
        tail += struct.pack("<II", self._crc & 0xFFFFFFFF, self._size & 0xFFFFFFFF)
        if not self._header_sent:
            # 整条正文为空时仍产出合法的空 gzip 流
            return _GZIP_HEADER + tail
        return tail


class GzipStreamReader:
    """流式 gunzip：逐块喂入 gzip 字节，逐块吐出还原字节，末尾校验 CRC/长度。"""

    def __init__(self):
        self._decompressor = zlib.decompressobj(-zlib.MAX_WBITS)
        self._crc = zlib.crc32(b"")
        self._size = 0
        self._buffer = b""
        self._header_checked = False
        self._finished = False

    def feed(self, chunk: bytes) -> bytes:
        if self._finished:
            raise RuntimeError("gzip 流已经结束")
        if not chunk:
            return b""
        self._buffer += chunk
        if not self._header_checked:
            if len(self._buffer) < 10:
                return b""
            if self._buffer[:2] != b"\x1f\x8b":
                raise ValueError("不是合法的 gzip 数据（magic 不匹配）")
            if self._buffer[2] != 8:
                raise ValueError("仅支持 DEFLATE 压缩方法的 gzip 流")
            self._buffer = self._buffer[10:]
            self._header_checked = True
        out = self._decompressor.decompress(self._buffer)
        self._buffer = b""
        if out:
            self._crc = zlib.crc32(out, self._crc)
            self._size += len(out)
        return out

    def finish(self) -> bytes:
        """输入结束时调用：处理残留并校验 gzip 尾部的 CRC32/ISIZE。"""
        if self._finished:
            return b""
        if not self._header_checked:
            raise ValueError("gzip 流不完整：缺少头部")
        # decompressobj 的 unused_data 即 gzip 尾部 8 字节（deflate 流结束之后）
        out = self._decompressor.flush()
        if out:
            self._crc = zlib.crc32(out, self._crc)
            self._size += len(out)
        trailer = self._buffer + self._decompressor.unused_data
        if len(trailer) < _GZIP_TAIL_SIZE:
            raise ValueError("gzip 流不完整：缺少 CRC/长度尾部")
        crc, isize = struct.unpack("<II", trailer[:_GZIP_TAIL_SIZE])
        if crc != (self._crc & 0xFFFFFFFF):
            raise ValueError("gzip CRC32 校验失败：正文在传输中损坏")
        if isize != (self._size & 0xFFFFFFFF):
            raise ValueError("gzip ISIZE 校验失败：还原长度不匹配")
        self._finished = True
        return out
