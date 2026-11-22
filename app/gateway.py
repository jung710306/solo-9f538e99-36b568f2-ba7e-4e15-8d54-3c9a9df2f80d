"""HTTP/1.1 上传网关（h11 + asyncio），支持按需 gzip。

约定（对应需求）：

* 每条 TCP 连接只处理一次 POST，请求必须带 ``Content-Length`` 与
  ``Expect: 100-continue``，否则直接回 4xx；
* 网关先把**不带正文、不带 content-encoding** 的初步请求头转发给源站，
  在收到源站 ``100 Continue`` 之前绝不转发正文，也不向终端回 100；
* 源站回 100 后，网关向终端回**恰好一次** 100，随后读取正文前 16 KiB
  （小包即全包）试压，决定使用 ``identity`` 还是 ``gzip``：
    - ``identity``（省不下 1/8）：复用这条已许可的源站连接，按原
      ``Content-Length`` 流式直传；
    - ``gzip``（至少省 1/8）：关闭初步连接后再开一条新的源站连接，发带
      ``Content-Encoding: gzip`` 与 ``Transfer-Encoding: chunked`` 的换请求，
      重新等源站许可；同一时刻最多占用一条源站连接；
* 换请求被源站在许可阶段拒收：原样转回源站最终响应；等许可超时：回 504；
  两种情况下都不会把正文发给换请求；
* 两种编码都流式转发；源站完整还原诊断包后才计成功；
* 源站在转发途中提前给最终响应（中途拒收）：立即停止读取/转发正文，
  终端不必发完 body 就能拿到最终响应；
* 一条连接处理完即关，不做 keep-alive 复用。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time

import h11

from .compression import GZIP, GzipStreamWriter, decide_encoding
from .config import Settings
from .h11io import (
    PausedError,
    PeerClosed,
    filter_forward_headers,
    read_event,
    send_event,
    send_simple_response,
    status_phrase,
)

log = logging.getLogger("gateway")


class GatewayError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def _header(headers, name: bytes) -> bytes | None:
    for key, value in headers:
        if key.lower() == name:
            return value
    return None


def _validate_request(request: h11.Request) -> int:
    """返回需要上传的正文长度；不合法时抛 GatewayError。"""
    if request.method != b"POST":
        raise GatewayError(405, "网关只接受 POST 请求")
    expect = _header(request.headers, b"expect")
    if expect is None or b"100-continue" not in expect.lower():
        raise GatewayError(417, "请求必须带 Expect: 100-continue")
    if _header(request.headers, b"transfer-encoding") is not None:
        raise GatewayError(400, "网关仅支持 Content-Length，不支持 Transfer-Encoding")
    length_value = _header(request.headers, b"content-length")
    if length_value is None:
        raise GatewayError(411, "请求必须带 Content-Length")
    try:
        length = int(length_value)
    except ValueError:
        raise GatewayError(400, "Content-Length 不是合法整数")
    if length < 0:
        raise GatewayError(400, "Content-Length 不能为负数")
    return length


class BodyReader:
    """按 Content-Length 读取终端正文：先取试压前缀，再逐块吐出剩余部分。

    所有长度校验在这里统一完成（短包/超长/意外事件），上层只负责转发。
    h11 一次 socket 读取可能合并多个 Data 帧，故按字节切分并缓存多读部分。
    """

    def __init__(self, conn: h11.Connection, reader: asyncio.StreamReader,
                 total_length: int, settings: Settings):
        self._conn = conn
        self._reader = reader
        self._total = total_length
        self._settings = settings
        self._eom_seen = False
        self._carry = b""          # 已从 h11 读出但尚未交给上层的正文残片
        self._consumed = 0         # 已计入上层交付的字节数

    async def _read_event(self):
        return await read_event(self._conn, self._reader, self._settings.idle_timeout)

    async def _next_data(self) -> bytes | None:
        """返回下一段正文数据；消息正常结束返回 None。优先消费残片。"""
        if self._carry:
            chunk = self._carry
            self._carry = b""
            return chunk
        while True:
            event = await self._read_event()
            if isinstance(event, h11.Data):
                return event.data
            if isinstance(event, h11.EndOfMessage):
                self._eom_seen = True
                return None
            raise GatewayError(400, "读取请求正文时收到了意外事件")

    async def read_prefix(self) -> bytes:
        """读取试压前缀：最多 trial_bytes；正文更短时返回完整正文。"""
        wanted = min(self._settings.trial_bytes, self._total)
        parts: list[bytes] = []
        while self._consumed < wanted:
            chunk = await self._next_data()
            if chunk is None:
                if self._consumed != self._total:
                    raise GatewayError(
                        400, "请求正文短于 Content-Length 声明的长度"
                    )
                break
            remaining = wanted - self._consumed
            if len(chunk) > remaining:
                # h11 合并了多帧：切出前缀，残片留给后续流式阶段
                parts.append(chunk[:remaining])
                self._carry = chunk[remaining:]
                self._consumed += remaining
            else:
                parts.append(chunk)
                self._consumed += len(chunk)
                if self._consumed > self._total:
                    raise GatewayError(
                        400, "请求正文超过 Content-Length 声明的长度"
                    )
        return b"".join(parts)

    async def stream_remaining(self):
        """逐块产出剩余正文（按 Content-Length 截断），结束时自动消费 EOM。"""
        if self._eom_seen:
            return
        while self._consumed < self._total:
            chunk = await self._next_data()
            if chunk is None:
                raise GatewayError(
                    400, "请求正文短于 Content-Length 声明的长度"
                )
            remaining = self._total - self._consumed
            if len(chunk) > remaining:
                yield chunk[:remaining]
                self._carry = chunk[remaining:]
                self._consumed += remaining
                break
            yield chunk
            self._consumed += len(chunk)
        if self._consumed != self._total:
            raise GatewayError(400, "请求正文与 Content-Length 声明的长度不一致")

    async def ensure_end(self) -> None:
        """正文按长度读完后，确认终端侧的 EndOfMessage 已到达。"""
        if self._eom_seen:
            return
        # 残片理论上应为空（stream_remaining 已按长度截断）；防御性校验
        if self._carry:
            raise GatewayError(400, "请求正文超过 Content-Length 声明的长度")
        event = await self._read_event()
        if not isinstance(event, h11.EndOfMessage):
            raise GatewayError(400, "Content-Length 已读完但未收到消息结束标记")
        self._eom_seen = True


async def _open_origin(settings: Settings) -> tuple[h11.Connection, asyncio.StreamReader,
                                                    asyncio.StreamWriter]:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(settings.origin_host, settings.origin_port),
            timeout=settings.idle_timeout,
        )
    except (OSError, asyncio.TimeoutError) as exc:
        raise GatewayError(502, f"无法连接源站: {exc}")
    conn = h11.Connection(our_role=h11.CLIENT)
    return conn, reader, writer


async def _close_origin(writer: asyncio.StreamWriter | None) -> None:
    if writer is None:
        return
    with contextlib.suppress(Exception):
        writer.close()
        await writer.wait_closed()


async def _drain_terminal_body(body: "BodyReader", prefix: bytes,
                               total_length: int, peer) -> None:
    """换请求被拒/超时后读完并丢弃终端剩余正文。

    正文绝不再发往任何源站连接；读完再关终端连接，避免 TCP RST 让终端
    收不全已经发出的最终响应。终端提前断开则静默结束。
    """
    consumed = len(prefix)
    try:
        async for chunk in body.stream_remaining():
            consumed += len(chunk)
        await body.ensure_end()
    except (ConnectionError, BrokenPipeError, PeerClosed,
            h11.RemoteProtocolError, asyncio.TimeoutError, GatewayError) as exc:
        log.info("终端 %s 排空剩余正文时对端已离开: %s", peer, exc)
        return
    log.info("终端 %s 已丢弃剩余正文 %d/%d 字节（未发往源站）",
             peer, consumed, total_length)


async def _await_permission(
    origin: h11.Connection,
    origin_reader: asyncio.StreamReader,
    settings: Settings,
):
    """等待源站的许可响应。

    * 收到 100 → 返回该 :class:`h11.InformationalResponse`；
    * 收到最终响应（许可阶段拒收）→ 返回该 :class:`h11.Response`，
      调用方用 ``status_code != 100`` 区分；
    * 超时 → 抛 :class:`asyncio.TimeoutError`，由上层回 504。
    """
    event = await read_event(origin, origin_reader, settings.permission_timeout)
    if isinstance(event, h11.InformationalResponse) and event.status_code == 100:
        return event
    if not isinstance(event, h11.Response):
        raise GatewayError(502, "源站返回了无法识别的响应")
    if 100 <= event.status_code < 200:
        raise GatewayError(502, f"源站返回了不支持的 1xx 响应: {event.status_code}")
    return event  # 最终响应：调用方据此判断“已拒收”


async def _forward_origin_final_response(
    terminal: h11.Connection,
    terminal_writer: asyncio.StreamWriter,
    origin: h11.Connection,
    origin_reader: asyncio.StreamReader,
    settings: Settings,
    first_event: h11.Response | None = None,
) -> None:
    """把源站的最终响应（含 body）完整转发给终端。"""
    event = first_event
    while True:
        if event is None:
            event = await read_event(origin, origin_reader, settings.idle_timeout)
        if isinstance(event, h11.ConnectionClosed):
            raise PeerClosed("源站在响应结束前关闭连接")
        if isinstance(event, h11.Response):
            headers = filter_forward_headers(event.headers)
            forwarded = h11.Response(
                status_code=event.status_code,
                headers=headers,
                reason=event.reason or status_phrase(event.status_code),
            )
            await send_event(terminal, terminal_writer, forwarded)
        elif isinstance(event, h11.Data):
            await send_event(terminal, terminal_writer, event)
        elif isinstance(event, h11.EndOfMessage):
            # 终端侧连接一律不复用
            await send_event(
                terminal, terminal_writer, h11.EndOfMessage(headers=event.headers)
            )
            return
        event = None


def _preliminary_headers(request: h11.Request, settings: Settings):
    """初步转发的请求头：剔除逐跳头与 content-encoding，重写 Host。

    正文尚未决定编码，不能把终端自带的 Content-Encoding 带给源站；
    Expect: 100-continue 保留，让源站对“无正文的初步请求”发许可。
    """
    headers = filter_forward_headers(
        request.headers,
        host_value=f"{settings.origin_host}:{settings.origin_port}",
    )
    return [(n, v) for n, v in headers if n.lower() != b"content-encoding"]


def _gzip_switch_headers(request: h11.Request, settings: Settings,
                         original_length: int):
    """gzip 换请求的请求头。

    压缩后长度事先未知，源站又是 h11（支持 chunked），故改用
    ``Transfer-Encoding: chunked``，并显式声明 ``Content-Encoding: gzip``
    与原始正文长度，继续带 ``Expect: 100-continue`` 重新要许可。
    """
    drop = {
        b"content-length", b"transfer-encoding", b"content-encoding",
        b"expect", b"connection",
    }
    headers = [
        (n, v) for n, v in filter_forward_headers(
            request.headers,
            host_value=f"{settings.origin_host}:{settings.origin_port}",
        )
        if n.lower() not in drop
    ]
    headers.extend([
        (b"content-encoding", b"gzip"),
        (b"transfer-encoding", b"chunked"),
        (b"expect", b"100-continue"),
        (b"x-original-content-length", str(original_length).encode("ascii")),
        (b"connection", b"close"),
    ])
    return headers


async def _pump_identity(
    body: BodyReader,
    prefix: bytes,
    total_length: int,
    origin: h11.Connection,
    origin_writer: asyncio.StreamWriter,
) -> None:
    """identity 路径：前缀 + 剩余正文按原 Content-Length 流式直传。"""
    if prefix:
        await send_event(origin, origin_writer, h11.Data(data=prefix))
    sent = len(prefix)
    async for chunk in body.stream_remaining():
        await send_event(origin, origin_writer, h11.Data(data=chunk))
        sent += len(chunk)
    await body.ensure_end()
    if sent != total_length:
        raise GatewayError(400, "请求正文与 Content-Length 声明的长度不一致")
    await send_event(origin, origin_writer, h11.EndOfMessage())


async def _pump_gzip(
    body: BodyReader,
    prefix: bytes,
    origin: h11.Connection,
    origin_writer: asyncio.StreamWriter,
    settings: Settings,
) -> None:
    """gzip 路径：前缀 + 剩余正文边收边压，按 chunked 流式发给源站。"""
    gzip_writer = GzipStreamWriter(level=settings.gzip_level)

    async def emit(raw: bytes) -> None:
        if not raw:
            return
        wire = gzip_writer.feed(raw)
        if wire:
            await send_event(origin, origin_writer, h11.Data(data=wire))

    await emit(prefix)
    async for chunk in body.stream_remaining():
        await emit(chunk)
    await body.ensure_end()
    tail = gzip_writer.finish()
    if tail:
        await send_event(origin, origin_writer, h11.Data(data=tail))
    # chunked 请求的结束标记（h11 会生成最后一个 0 长度 chunk）
    await send_event(origin, origin_writer, h11.EndOfMessage())


async def _run_pump_and_relay(
    pump_task: asyncio.Task,
    relay_task: asyncio.Task,
    peer,
) -> None:
    """正文转发与源站最终响应转发并行；谁先结束都要正确收敛另一个。"""
    try:
        done, _pending = await asyncio.wait(
            {pump_task, relay_task}, return_when=asyncio.FIRST_COMPLETED,
        )
    except asyncio.CancelledError:
        pump_task.cancel()
        relay_task.cancel()
        raise

    if relay_task in done:
        # 源站中途拒收（或在 body 转发完前后很快回了响应）：
        # 立即停止转发，终端无需发完正文
        pump_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await pump_task
        exc = relay_task.exception()
        if exc is not None:
            raise exc
        log.info("终端 %s 源站最终响应已转回，停止正文转发", peer)
    else:
        # 正文已全部转发且 pump 正常结束：等 relay 把源站最终响应转完，
        # 不取消它，避免重复转发响应头
        exc = pump_task.exception()
        if exc is not None:
            relay_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await relay_task
            raise exc
        await relay_task


async def handle_terminal(
    terminal_reader: asyncio.StreamReader,
    terminal_writer: asyncio.StreamWriter,
    settings: Settings,
) -> None:
    peer = terminal_writer.get_extra_info("peername")
    started = time.monotonic()
    terminal = h11.Connection(our_role=h11.SERVER)
    origin: h11.Connection | None = None
    origin_reader: asyncio.StreamReader | None = None
    origin_writer: asyncio.StreamWriter | None = None
    try:
        # ---- 阶段 1：读取并校验终端请求头 ---------------------------------
        try:
            event = await read_event(terminal, terminal_reader, settings.idle_timeout)
        except (asyncio.TimeoutError, PeerClosed):
            log.info("终端 %s 在发送请求头前断开/超时", peer)
            return
        if not isinstance(event, h11.Request):
            await send_simple_response(terminal, terminal_writer, 400,
                                       b"expected an HTTP request\n")
            return
        request: h11.Request = event
        try:
            total_length = _validate_request(request)
        except GatewayError as exc:
            log.info("终端 %s 请求被拒: %s %s", peer, exc.status, exc.message)
            await send_simple_response(
                terminal, terminal_writer, exc.status,
                f"{exc.message}\n".encode("utf-8"),
            )
            return

        # ---- 阶段 2：连接源站，转发初步请求头（无正文、无 content-encoding）
        origin, origin_reader, origin_writer = await _open_origin(settings)
        await send_event(
            origin,
            origin_writer,
            h11.Request(method=request.method, target=request.target,
                        headers=_preliminary_headers(request, settings)),
        )

        # ---- 阶段 3：等源站初步许可 ---------------------------------------
        try:
            permission = await _await_permission(origin, origin_reader, settings)
        except asyncio.TimeoutError:
            log.warning("终端 %s 等待源站初步许可超时，回 504", peer)
            await send_simple_response(
                terminal, terminal_writer, 504,
                b"origin did not grant 100-continue permission in time\n",
            )
            return
        except GatewayError as exc:
            await send_simple_response(
                terminal, terminal_writer, exc.status,
                f"{exc.message}\n".encode("utf-8"),
            )
            return

        if permission.status_code != 100:
            # 源站在初步许可阶段直接拒收：转回最终响应，正文一字不转
            log.info("终端 %s 源站初步许可阶段拒收 %s（正文不转发）",
                     peer, permission.status_code)
            await _forward_origin_final_response(
                terminal, terminal_writer, origin, origin_reader,
                settings, first_event=permission,
            )
            return

        # 源站初步许可到达 → 向终端回恰好一次 100，终端随后才会发正文
        await send_event(
            terminal, terminal_writer,
            h11.InformationalResponse(status_code=100, headers=[]),
        )

        # ---- 阶段 4：读试压前缀并决定编码 ---------------------------------
        body = BodyReader(terminal, terminal_reader, total_length, settings)
        prefix = await body.read_prefix()
        encoding = decide_encoding(
            prefix,
            level=settings.gzip_level,
            min_saving_ratio=settings.min_saving_ratio,
        )
        log.info("终端 %s 正文 %d 字节，试压前缀 %d 字节，选定编码 %s",
                 peer, total_length, len(prefix), encoding)

        # ---- 阶段 5：按编码流式转发 ---------------------------------------
        if encoding != GZIP:
            # identity：复用这条已许可的源站连接，原 Content-Length 直传
            pump_task = asyncio.create_task(
                _pump_identity(body, prefix, total_length, origin, origin_writer)
            )
            relay_task = asyncio.create_task(
                _forward_origin_final_response(
                    terminal, terminal_writer, origin, origin_reader, settings,
                )
            )
            await _run_pump_and_relay(pump_task, relay_task, peer)
            return

        # gzip：先关闭初步连接（保证同一时刻最多一条源站连接），
        # 再开换请求并重新等许可；正文只发给获许可的换请求
        await _close_origin(origin_writer)
        origin_writer = None
        try:
            origin, origin_reader, origin_writer = await _open_origin(settings)
        except GatewayError:
            # 打不开第二条源站连接：回错后仍排空终端正文再关连接
            await _drain_terminal_body(body, prefix, total_length, peer)
            raise
        await send_event(
            origin,
            origin_writer,
            h11.Request(
                method=request.method,
                target=request.target,
                headers=_gzip_switch_headers(request, settings, total_length),
            ),
        )
        try:
            switch_permission = await _await_permission(
                origin, origin_reader, settings
            )
        except asyncio.TimeoutError:
            log.warning("终端 %s gzip 换请求等待源站许可超时，回 504", peer)
            await send_simple_response(
                terminal, terminal_writer, 504,
                b"origin did not grant permission for the gzip switch request\n",
            )
            await _drain_terminal_body(body, prefix, total_length, peer)
            return
        except GatewayError as exc:
            await send_simple_response(
                terminal, terminal_writer, exc.status,
                f"{exc.message}\n".encode("utf-8"),
            )
            await _drain_terminal_body(body, prefix, total_length, peer)
            return
        if switch_permission.status_code != 100:
            # 换请求被源站拒收：原样转回源站响应，正文不发给换请求
            log.info("终端 %s gzip 换请求被源站拒收 %s（正文不转发给换请求）",
                     peer, switch_permission.status_code)
            await _forward_origin_final_response(
                terminal, terminal_writer, origin, origin_reader,
                settings, first_event=switch_permission,
            )
            await _drain_terminal_body(body, prefix, total_length, peer)
            return

        # 换请求获许可 → 边收边压，chunked 流式转发，同时监听源站最终响应
        pump_task = asyncio.create_task(
            _pump_gzip(body, prefix, origin, origin_writer, settings)
        )
        relay_task = asyncio.create_task(
            _forward_origin_final_response(
                terminal, terminal_writer, origin, origin_reader, settings,
            )
        )
        await _run_pump_and_relay(pump_task, relay_task, peer)

    except GatewayError as exc:
        log.info("终端 %s 网关错误: %s %s", peer, exc.status, exc.message)
        with contextlib.suppress(Exception):
            await send_simple_response(
                terminal, terminal_writer, exc.status,
                f"{exc.message}\n".encode("utf-8"),
            )
    except PausedError as exc:
        log.warning("终端 %s 协议暂停: %s", peer, exc)
        with contextlib.suppress(Exception):
            await send_simple_response(terminal, terminal_writer, 400,
                                       b"unsupported connection state\n")
    except (PeerClosed, ConnectionError, BrokenPipeError, h11.RemoteProtocolError) as exc:
        log.info("终端 %s 连接异常: %s", peer, exc)
    except asyncio.TimeoutError:
        log.warning("终端 %s 读写超时", peer)
        with contextlib.suppress(Exception):
            await send_simple_response(terminal, terminal_writer, 504,
                                       b"gateway I/O timeout\n")
    except Exception:  # pragma: no cover - 兜底，避免单连接异常拖垮服务
        log.exception("终端 %s 处理失败", peer)
        with contextlib.suppress(Exception):
            await send_simple_response(terminal, terminal_writer, 502,
                                       b"gateway internal error\n")
    finally:
        await _close_origin(origin_writer)
        with contextlib.suppress(Exception):
            terminal_writer.close()
            await terminal_writer.wait_closed()
        log.info("终端 %s 连接结束，耗时 %.1f ms",
                 peer, (time.monotonic() - started) * 1000)


async def serve(settings: Settings) -> None:
    server = await asyncio.start_server(
        lambda r, w: handle_terminal(r, w, settings),
        host=settings.gateway_host, port=settings.gateway_port,
    )
    log.info("上传网关监听 %s:%s（源站 %s:%s，许可超时 %.1fs，试压 %d 字节）",
             settings.gateway_host, settings.gateway_port,
             settings.origin_host, settings.origin_port,
             settings.permission_timeout, settings.trial_bytes)
    async with server:
        await server.serve_forever()


def main() -> None:  # pragma: no cover
    from .config import env_settings

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(serve(env_settings()))


if __name__ == "__main__":  # pragma: no cover
    main()
