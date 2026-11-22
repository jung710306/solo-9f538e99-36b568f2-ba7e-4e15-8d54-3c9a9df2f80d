"""本地样例源站（h11 + asyncio），支持 gzip 还原与线上/还原字节统计。

提供的路径：

* ``POST /accept``      —— 正常放行：先回 100，读完整个 body；若请求带
                           ``Content-Encoding: gzip`` 则流式还原，**完整还原
                           诊断包后才计成功**，分别统计线上字节与还原字节
* ``POST /reject``      —— 看了请求头直接拒收（回 403），**不发 100、不读 body**
* ``POST /reject-mid``  —— 先回 100，读够 ``REJECT_AFTER_BYTES`` 字节后中途回 413，
                           不再读取剩余正文
* ``POST /reject-gzip`` —— 换请求演练：gzip 请求在许可阶段直接回 415（不读正文），
                           非 gzip 请求按 /accept 处理
* ``POST /hang``        —— 收到请求头后保持沉默，用来制造初步许可超时（网关回 504）
* ``POST /hang-gzip``   —— 仅对 gzip 换请求保持沉默，制造换请求许可超时
* ``GET  /stats``       —— 返回各路径请求数、线上正文字节、还原后字节等统计
* ``POST /stats/reset`` —— 清零计数器

每条连接同样只处理一个请求。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import zlib
from dataclasses import dataclass, field

import h11

from .compression import GzipStreamReader
from .config import Settings
from .h11io import (
    PausedError,
    read_event,
    send_event,
)

log = logging.getLogger("origin")


@dataclass
class OriginStats:
    """任务安全的源站计数器。"""

    requests: dict[str, int] = field(default_factory=dict)
    successes: dict[str, int] = field(default_factory=dict)
    # 线上字节：网关实际发来的请求正文字节（gzip 时即压缩后字节）
    wire_bytes: dict[str, int] = field(default_factory=dict)
    # 还原字节：gzip 解压后的原始字节；identity 时与线上字节相同
    restored_bytes: dict[str, int] = field(default_factory=dict)
    # 并发连接观测：验证“每次上传同一时刻最多一条源站连接”
    active_connections: int = 0
    max_concurrent_connections: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def record_request(self) -> None:
        async with self._lock:
            self.active_connections += 1
            self.max_concurrent_connections = max(
                self.max_concurrent_connections, self.active_connections
            )

    async def record_connection_end(self) -> None:
        async with self._lock:
            self.active_connections = max(0, self.active_connections - 1)

    async def record_rejection(self, path: str, wire: int = 0) -> None:
        """许可阶段拒收（wire=0）或中途拒收（wire 为拒收前已读线上字节）。

        不计成功；wire_bytes 仍累计，便于核对源站实际读到的字节。
        """
        async with self._lock:
            self.requests[path] = self.requests.get(path, 0) + 1
            if wire:
                self.wire_bytes[path] = self.wire_bytes.get(path, 0) + wire

    async def record_success(self, path: str, wire: int, restored: int) -> None:
        """只有完整读完（gzip 还需完整还原并通过 CRC 校验）才计成功。"""
        async with self._lock:
            self.requests[path] = self.requests.get(path, 0) + 1
            self.successes[path] = self.successes.get(path, 0) + 1
            self.wire_bytes[path] = self.wire_bytes.get(path, 0) + wire
            self.restored_bytes[path] = self.restored_bytes.get(path, 0) + restored

    async def snapshot(self) -> dict:
        async with self._lock:
            return {
                "requests": dict(sorted(self.requests.items())),
                "successes": dict(sorted(self.successes.items())),
                "wire_bytes": dict(sorted(self.wire_bytes.items())),
                # body_bytes 保留为线上字节别名，兼容旧字段名
                "body_bytes": dict(sorted(self.wire_bytes.items())),
                "restored_bytes": dict(sorted(self.restored_bytes.items())),
                "total_wire_bytes": sum(self.wire_bytes.values()),
                "total_restored_bytes": sum(self.restored_bytes.values()),
                "active_connections": self.active_connections,
                "max_concurrent_connections": self.max_concurrent_connections,
            }

    async def reset(self) -> None:
        async with self._lock:
            self.requests.clear()
            self.successes.clear()
            self.wire_bytes.clear()
            self.restored_bytes.clear()
            self.active_connections = 0
            self.max_concurrent_connections = 0


def _header(headers, name: bytes) -> bytes | None:
    for key, value in headers:
        if key.lower() == name:
            return value
    return None


def _json_response(status: int, payload: dict) -> tuple[h11.Response, h11.Data,
                                                        h11.EndOfMessage]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    response = h11.Response(
        status_code=status,
        headers=[
            (b"content-type", b"application/json; charset=utf-8"),
            (b"content-length", str(len(body)).encode("ascii")),
            (b"connection", b"close"),
        ],
    )
    return response, h11.Data(data=body), h11.EndOfMessage()


async def _send_json(conn, writer, status: int, payload: dict) -> None:
    for event in _json_response(status, payload):
        await send_event(conn, writer, event)


async def _drain_body_until(
    conn: h11.Connection,
    reader: asyncio.StreamReader,
    limit: int | None,
    idle_timeout: float,
) -> int:
    """读取请求正文；``limit`` 为 None 时读完整条 body，否则读到该字节数即停。

    同时兼容 Content-Length 与 chunked：h11 负责解帧，这里只统计 Data 字节。
    返回实际读取的正文字节数。
    """
    received = 0
    while True:
        event = await read_event(conn, reader, idle_timeout)
        if isinstance(event, h11.Data):
            received += len(event.data)
            if limit is not None and received >= limit:
                return received
        elif isinstance(event, h11.EndOfMessage):
            return received
        elif isinstance(event, h11.ConnectionClosed):
            return received


async def _read_and_restore_body(
    conn: h11.Connection,
    reader: asyncio.StreamReader,
    idle_timeout: float,
    gzipped: bool,
) -> tuple[int, int]:
    """读完整个请求正文；gzip 时流式还原。

    返回 ``(线上字节数, 还原字节数)``。gzip CRC/长度校验失败时抛 ValueError，
    调用方据此回 502 且不计成功。
    """
    gunzip = GzipStreamReader() if gzipped else None
    wire = 0
    restored = 0
    while True:
        event = await read_event(conn, reader, idle_timeout)
        if isinstance(event, h11.Data):
            chunk = event.data
            wire += len(chunk)
            if gunzip is not None:
                plain = gunzip.feed(chunk)
                restored += len(plain)
        elif isinstance(event, h11.EndOfMessage):
            if gunzip is not None:
                tail = gunzip.finish()  # 校验失败会抛 ValueError
                restored += len(tail)
            else:
                restored = wire
            return wire, restored
        elif isinstance(event, h11.ConnectionClosed):
            raise ConnectionError("源站在正文结束前关闭了连接")


async def _handle(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    settings: Settings,
    stats: OriginStats,
) -> None:
    conn = h11.Connection(our_role=h11.SERVER)
    peer = writer.get_extra_info("peername")
    await stats.record_request()
    try:
        event = await read_event(conn, reader, settings.idle_timeout)
        if not isinstance(event, h11.Request):
            await _send_json(conn, writer, 400, {"error": "expected request"})
            return

        target = event.target.decode("latin-1").split("?", 1)[0]
        log.info("源站收到 %s %s 来自 %s", event.method.decode(), target, peer)

        if event.method == b"GET" and target == "/stats":
            await _send_json(conn, writer, 200, await stats.snapshot())
            return
        if event.method == b"POST" and target == "/stats/reset":
            await stats.reset()
            await _send_json(conn, writer, 200, {"reset": True})
            return
        if event.method != b"POST":
            await _send_json(conn, writer, 405, {"error": "POST only"})
            return

        if target == "/reject":
            # 许可阶段直接拒收：不发 100、不读任何正文
            await stats.record_rejection(target)
            await _send_json(
                conn, writer, 403,
                {"error": "rejected by origin before body", "path": target},
            )
            log.info("源站拒收 %s（正文未读）", target)
            return

        if target == "/hang":
            # 保持沉默直到对端断开，用来触发网关的许可超时
            await stats.record_rejection(target)
            log.info("源站对 %s 保持沉默，等待对端关闭……", target)
            try:
                await read_event(conn, reader, settings.idle_timeout * 6)
            except (asyncio.TimeoutError, ConnectionError, PausedError,
                    h11.RemoteProtocolError):
                pass
            return

        if target not in ("/accept", "/reject-mid", "/reject-gzip", "/hang-gzip"):
            await _send_json(conn, writer, 404, {"error": f"unknown path {target}"})
            return

        encoding_header = _header(event.headers, b"content-encoding")
        gzipped = encoding_header is not None and b"gzip" in encoding_header.lower()
        original_length = _header(event.headers, b"x-original-content-length")

        # 换请求演练路径：只对 gzip 换请求生效
        if target == "/reject-gzip" and gzipped:
            await stats.record_rejection(target)
            await _send_json(
                conn, writer, 415,
                {
                    "error": "origin refuses gzip switch request before body",
                    "path": target,
                    "content_encoding": encoding_header.decode("latin-1"),
                },
            )
            log.info("源站拒收 gzip 换请求 %s（正文未读）", target)
            return

        if target == "/hang-gzip" and gzipped:
            await stats.record_rejection(target)
            log.info("源站对 gzip 换请求 %s 保持沉默……", target)
            try:
                await read_event(conn, reader, settings.idle_timeout * 6)
            except (asyncio.TimeoutError, ConnectionError, PausedError,
                    h11.RemoteProtocolError):
                pass
            return

        if target == "/reject-mid":
            # 先放行（100 Continue），读够阈值后立刻拒收，剩余正文不再读
            await send_event(
                conn, writer,
                h11.InformationalResponse(status_code=100, headers=[]),
            )
            received = await _drain_body_until(
                conn, reader, settings.reject_after_bytes, settings.idle_timeout
            )
            await stats.record_rejection(target, wire=received)
            await _send_json(
                conn, writer, 413,
                {
                    "error": "payload too large: rejected mid-stream",
                    "path": target,
                    "received_before_reject": received,
                },
            )
            log.info("源站中途拒收 %s，拒收前已读 %d 字节", target, received)
            return

        # /accept（以及 reject-gzip/hang-gzip 的非 gzip 情形）：先放行
        await send_event(
            conn, writer,
            h11.InformationalResponse(status_code=100, headers=[]),
        )
        try:
            wire, restored = await _read_and_restore_body(
                conn, reader, settings.idle_timeout, gzipped
            )
        except (ValueError, zlib.error) as exc:
            # gzip 流损坏/不完整：诊断包未完整还原，不计成功
            await stats.record_rejection(target)
            await _send_json(
                conn, writer, 502,
                {"error": f"failed to restore gzip body: {exc}", "path": target},
            )
            log.warning("源站还原 %s 失败: %s", target, exc)
            return

        # 完整还原诊断包，至此才计成功
        await stats.record_success(target, wire, restored)
        await _send_json(
            conn, writer, 200,
            {
                "ok": True,
                "path": target,
                "encoding": "gzip" if gzipped else "identity",
                "wire_bytes": wire,
                "restored_bytes": restored,
                "declared_original_length": (
                    int(original_length) if original_length is not None else None
                ),
            },
        )
        log.info(
            "源站收完 %s：编码 %s，线上 %d 字节，还原 %d 字节，回 200",
            target, "gzip" if gzipped else "identity", wire, restored,
        )

    except (ConnectionError, BrokenPipeError, h11.RemoteProtocolError,
            asyncio.TimeoutError, PausedError) as exc:
        log.info("源站连接异常: %s", exc)
    except Exception:  # pragma: no cover
        log.exception("源站处理失败")
    finally:
        await stats.record_connection_end()
        with contextlib.suppress(Exception):
            writer.close()
            await writer.wait_closed()


async def serve(settings: Settings, stats: OriginStats | None = None) -> None:
    stats = stats or OriginStats()
    handlers: set[asyncio.Task] = set()

    def _spawn(reader, writer):
        task = asyncio.create_task(_handle(reader, writer, settings, stats))
        handlers.add(task)
        task.add_done_callback(handlers.discard)

    server = await asyncio.start_server(
        _spawn,
        host="0.0.0.0", port=settings.origin_port,
    )
    log.info("样例源站监听 0.0.0.0:%s（中途拒收阈值 %d 字节）",
             settings.origin_port, settings.reject_after_bytes)
    async with server:
        await server.serve_forever()
    # 服务停止时取消仍在挂起的连接处理（如 /hang 的长等待）
    for task in list(handlers):
        task.cancel()
    for task in list(handlers):
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


def main() -> None:  # pragma: no cover
    from .config import env_settings

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(serve(env_settings()))


if __name__ == "__main__":  # pragma: no cover
    main()
