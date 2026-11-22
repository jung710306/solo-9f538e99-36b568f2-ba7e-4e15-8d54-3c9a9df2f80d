"""端到端测试：按需 gzip 编码决策、两种编码的流式转发与完整还原、
换请求拒收/超时、许可前拒收、中途拒收、许可超时、连接只处理一次。"""

from __future__ import annotations

import asyncio
import contextlib
import sys
from pathlib import Path

import h11
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.compression import GZIP, IDENTITY, decide_encoding  # noqa: E402
from app.h11io import read_event, send_event  # noqa: E402
from app.rawclient import ARCHIVE, LOGS, make_payload, upload_once  # noqa: E402
from tests.harness import Harness  # noqa: E402


@pytest.fixture
def harness():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    h = loop.run_until_complete(
        Harness(permission_timeout=1.5, reject_after_bytes=4096).start()
    )
    yield h
    loop.run_until_complete(h.stop())
    loop.close()
    asyncio.set_event_loop(None)


def _timeline_events(result) -> list[str]:
    return [item["event"] for item in result.timeline]


def _event_time(result, name: str) -> float:
    for item in result.timeline:
        if item["event"] == name:
            return item["t_ms"]
    raise AssertionError(f"事件 {name} 未出现: {result.timeline}")


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


# ======================================= 编码决策（前 16KiB 试压，至少省 1/8）
def test_decide_encoding_threshold():
    # 重复日志压得动 → gzip
    logs = make_payload(LOGS, 16 * 1024)
    assert decide_encoding(logs) == GZIP
    # 已压缩/高熵样本省不出 1/8 → identity
    archive = make_payload(ARCHIVE, 16 * 1024)
    assert decide_encoding(archive) == IDENTITY
    # 空正文 → identity
    assert decide_encoding(b"") == IDENTITY
    # 小包取全包：极小的高熵样本同样直传
    assert decide_encoding(make_payload(ARCHIVE, 100)) == IDENTITY


# ----------------------------------------------- gzip：重复日志被压缩并完整还原
def test_accept_logs_uses_gzip_and_origin_restores(harness):
    host, port = harness.gateway_addr
    body_size = 120_000

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/accept", body_size,
                                   payload_kind=LOGS)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.error is None
    assert result.status_code == 200
    assert result.got_100 is True
    # 100 Continue 有且仅有一次（初步许可 + 换请求许可对终端只表现为一次）
    assert result.continue_count == 1
    # 终端发出的仍是原始正文
    assert result.body_bytes_sent == body_size
    # 源站回执：gzip 编码，线上字节显著变小，还原字节与原文一致
    assert result.origin_json["encoding"] == "gzip"
    wire = result.origin_json["wire_bytes"]
    restored = result.origin_json["restored_bytes"]
    assert restored == body_size
    assert wire < body_size * 7 / 8  # 至少省 1/8 才会选 gzip
    # 源站统计与回执一致
    assert stats["wire_bytes"]["/accept"] == wire
    assert stats["restored_bytes"]["/accept"] == body_size
    assert stats["successes"]["/accept"] == 1
    # 每次上传同一时刻最多一条源站连接（初步连接与换请求连接不并存）
    assert stats["max_concurrent_connections"] <= 1
    # 时序：请求头 → 100 → 正文 → 最终响应
    events = _timeline_events(result)
    assert events.index("request_headers_sent") < events.index("recv_100_continue")
    assert events.index("recv_100_continue") < events.index("body_send_start")
    assert events.index("body_send_complete") < events.index("recv_final_response")


# ----------------------------------------- identity：已压缩样本直传，字节不变
def test_accept_archive_uses_identity_passthrough(harness):
    host, port = harness.gateway_addr
    body_size = 120_000

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/accept", body_size,
                                   payload_kind=ARCHIVE)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.error is None
    assert result.status_code == 200
    assert result.continue_count == 1
    assert result.body_bytes_sent == body_size
    assert result.origin_json["encoding"] == "identity"
    # 直传：线上字节 == 还原字节 == 原始长度
    assert result.origin_json["wire_bytes"] == body_size
    assert result.origin_json["restored_bytes"] == body_size
    assert stats["wire_bytes"]["/accept"] == body_size
    assert stats["restored_bytes"]["/accept"] == body_size
    assert stats["max_concurrent_connections"] <= 1


# ----------------------------- 小包（不足 16KiB）取全包试压，结论仍然正确
def test_small_body_takes_whole_payload_for_trial(harness):
    host, port = harness.gateway_addr

    async def scenario():
        await harness.stats.reset()
        logs = await upload_once(host, port, "/accept", 4096,
                                 payload_kind=LOGS)
        archive = await upload_once(host, port, "/accept", 4096,
                                    payload_kind=ARCHIVE)
        return logs, archive

    logs, archive = _run(scenario())
    assert logs.status_code == 200
    assert logs.origin_json["encoding"] == "gzip"
    assert logs.origin_json["restored_bytes"] == 4096
    assert archive.status_code == 200
    assert archive.origin_json["encoding"] == "identity"
    assert archive.origin_json["wire_bytes"] == 4096


# --------------- h11 合并帧回归：一次 socket 写入多个 Data 帧不得误判超长
def test_coalesced_data_frames_are_split_by_byte_length(harness):
    host, port = harness.gateway_addr
    body = make_payload(ARCHIVE, 40_000)  # identity，试压窗口外仍有正文

    async def scenario():
        await harness.stats.reset()
        reader, writer = await asyncio.open_connection(host, port)
        conn = h11.Connection(our_role=h11.CLIENT)
        await send_event(conn, writer, h11.Request(
            method=b"POST", target=b"/accept",
            headers=[
                (b"host", b"t"),
                (b"expect", b"100-continue"),
                (b"content-length", str(len(body)).encode("ascii")),
                (b"connection", b"close"),
            ],
        ))
        event = await read_event(conn, reader, 5)
        assert isinstance(event, h11.InformationalResponse)
        # 手工把多个 Data 事件序列化后一次性 write，强制对端合并读取
        frames = b"".join(
            conn.send(h11.Data(data=body[i:i + 1000]))
            for i in range(0, len(body), 1000)
        )
        writer.write(frames)
        await writer.drain()
        await send_event(conn, writer, h11.EndOfMessage())
        response_body = b""
        status = None
        while True:
            event = await read_event(conn, reader, 5)
            if isinstance(event, h11.Response):
                status = event.status_code
            elif isinstance(event, h11.Data):
                response_body += event.data
            elif isinstance(event, h11.EndOfMessage):
                break
        writer.close()
        return status, response_body

    import json as _json
    status, response_body = _run(scenario())
    assert status == 200, response_body
    data = _json.loads(response_body)
    assert data["encoding"] == "identity"
    assert data["wire_bytes"] == 40_000
    assert data["restored_bytes"] == 40_000


# --------------------------------------- 换请求被源站拒收：回传原响应，不转正文
def test_gzip_switch_rejected_forwards_origin_response(harness):
    host, port = harness.gateway_addr
    body_size = 120_000  # 重复日志 → 网关必然选 gzip 并发起换请求

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/reject-gzip", body_size,
                                   payload_kind=LOGS, permission_timeout=5)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.got_100 is True            # 初步许可的 100 已经发给终端
    assert result.continue_count == 1        # 不会因为换请求再发一次 100
    assert result.status_code == 415         # 源站对换请求的原响应被转回
    assert b"gzip" in result.response_body.lower()
    # 正文只发给获许可的请求：换请求被拒，源站线上正文 0 字节
    assert stats["wire_bytes"].get("/reject-gzip", 0) == 0
    assert stats["successes"].get("/reject-gzip", 0) == 0
    # 终端仍把正文推给了网关（网关在本地缓冲/读完后丢弃），但没有发往源站
    assert stats["max_concurrent_connections"] <= 1


# --------------------------------- 换请求许可超时：网关回 504，正文不发源站
def test_gzip_switch_permission_timeout_returns_504(harness):
    host, port = harness.gateway_addr
    body_size = 120_000

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/hang-gzip", body_size,
                                   payload_kind=LOGS, permission_timeout=5)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.got_100 is True
    assert result.continue_count == 1
    assert result.status_code == 504
    assert stats["wire_bytes"].get("/hang-gzip", 0) == 0
    assert stats["successes"].get("/hang-gzip", 0) == 0


# ------------------------------------------------------- 源站许可前直接拒收
def test_reject_before_permission_forwards_no_body(harness):
    host, port = harness.gateway_addr

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/reject", 50_000,
                                   payload_kind=ARCHIVE, permission_timeout=5)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.got_100 is False
    assert result.continue_count == 0
    assert result.status_code == 403
    assert result.body_bytes_sent == 0
    assert "body_send_start" not in _timeline_events(result)
    assert stats["wire_bytes"].get("/reject", 0) == 0


# --------------------------- 中途拒收（identity 路径，高熵正文不会被 gzip）
def test_reject_mid_stream_terminal_need_not_finish(harness):
    host, port = harness.gateway_addr
    body_size = 100_000

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/reject-mid", body_size,
                                   payload_kind=ARCHIVE)
        await asyncio.sleep(0.2)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.got_100 is True
    assert result.status_code == 413
    events = _timeline_events(result)
    assert "body_send_aborted" in events
    assert result.body_bytes_sent < body_size
    assert _event_time(result, "recv_final_response") <= \
        _event_time(result, "body_send_aborted") + 5
    origin_received = stats["wire_bytes"].get("/reject-mid", 0)
    assert 4096 <= origin_received < body_size
    assert origin_received <= result.body_bytes_sent + 4096


# ------------------------------------------------------------- 初步许可超时 504
def test_permission_timeout_returns_504(harness):
    host, port = harness.gateway_addr

    async def scenario():
        await harness.stats.reset()
        result = await upload_once(host, port, "/hang", 30_000,
                                   payload_kind=ARCHIVE, permission_timeout=5)
        stats = await harness.stats.snapshot()
        return result, stats

    result, stats = _run(scenario())

    assert result.got_100 is False
    assert result.status_code == 504
    assert result.body_bytes_sent == 0
    assert stats["wire_bytes"].get("/hang", 0) == 0


# ------------------------------------------------- 每条连接只处理一次请求
def test_connection_handles_single_request_only(harness):
    host, port = harness.gateway_addr

    async def scenario():
        reader, writer = await asyncio.open_connection(host, port)
        conn = h11.Connection(our_role=h11.CLIENT)
        await send_event(conn, writer, h11.Request(
            method=b"POST", target=b"/accept",
            headers=[
                (b"host", b"test"),
                (b"expect", b"100-continue"),
                (b"content-length", b"5"),
                (b"connection", b"keep-alive"),
            ],
        ))
        event = await read_event(conn, reader, 5)
        assert isinstance(event, h11.InformationalResponse)
        assert event.status_code == 100
        await send_event(conn, writer, h11.Data(data=b"hello"))
        await send_event(conn, writer, h11.EndOfMessage())
        while True:
            event = await read_event(conn, reader, 5)
            if isinstance(event, h11.EndOfMessage):
                break
        try:
            chunk = await asyncio.wait_for(reader.read(1), timeout=3)
        except asyncio.TimeoutError:
            chunk = b"timeout"
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        return chunk

    chunk = _run(scenario())
    assert chunk == b""


# ------------------------------------------------ 非法请求的直接 4xx 拒绝
@pytest.mark.parametrize(
    "headers,expected_status",
    [
        ([(b"host", b"t"), (b"content-length", b"10")], 417),          # 缺 Expect
        ([(b"host", b"t"), (b"expect", b"100-continue")], 411),        # 缺 Content-Length
    ],
)
def test_invalid_requests_rejected(harness, headers, expected_status):
    host, port = harness.gateway_addr

    async def scenario():
        reader, writer = await asyncio.open_connection(host, port)
        conn = h11.Connection(our_role=h11.CLIENT)
        await send_event(conn, writer, h11.Request(
            method=b"POST", target=b"/accept", headers=headers,
        ))
        event = await read_event(conn, reader, 5)
        writer.close()
        return event.status_code

    status = _run(scenario())
    assert status == expected_status
