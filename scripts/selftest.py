#!/usr/bin/env python3
"""交付前自测脚本（按需 gzip 版）。

覆盖：
  1. gzip 路径（重复日志 /accept）：选 gzip、100 仅一次、源站完整还原且字节数一致
  2. identity 路径（已压缩样本 /accept）：省不出 1/8 直传，线上==还原==原文
  3. 小包试压（<16KiB 取全包）：两类样本各自选对编码
  4. 换请求许可阶段被拒（/reject-gzip）：回传源站 415，正文不发往源站
  5. 换请求许可超时（/hang-gzip）：网关回 504，正文不发往源站
  6. 初步许可前拒收（/reject）：终端收 403、正文 0 字节
  7. 中途拒收（/reject-mid，identity）：终端收 413 且无需发完
  8. 初步许可超时（/hang）：网关回 504，正文 0 字节
  9. 非法请求（缺 Expect / Content-Length）：网关直接 4xx
 10. 并发约束：每次上传同一时刻源站连接数 <= 1

直接运行：``python scripts/selftest.py``（需在仓库根目录、依赖已安装）。
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.compression import GZIP, IDENTITY, decide_encoding  # noqa: E402
from app.rawclient import ARCHIVE, LOGS, make_payload, upload_once  # noqa: E402
from tests.harness import Harness  # noqa: E402

PASS = "PASS"
FAIL = "FAIL"


def _check(label: str, condition: bool, detail: str = "") -> bool:
    mark = PASS if condition else FAIL
    print(f"  [{mark}] {label}" + (f" —— {detail}" if detail else ""))
    return bool(condition)


async def run() -> int:
    harness = await Harness(permission_timeout=1.5,
                            reject_after_bytes=4096).start()
    host, port = harness.gateway_addr
    failures = 0
    try:
        # ----------------------------------------------- 1. gzip：重复日志
        print("场景 1：重复日志 /accept（120KB，期望 gzip 流式压缩并完整还原）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/accept", 120_000,
                              payload_kind=LOGS, permission_timeout=5)
        stats = await harness.stats.snapshot()
        oj = r.origin_json or {}
        ok = [
            _check("收到且仅收到一次 100 Continue", r.continue_count == 1,
                   f"实际 {r.continue_count} 次"),
            _check("最终状态码 200", r.status_code == 200, f"实际 {r.status_code}"),
            _check("终端原始正文全部发出", r.body_bytes_sent == 120_000,
                   f"实际 {r.body_bytes_sent}"),
            _check("网关选用 gzip", oj.get("encoding") == "gzip",
                   f"实际 {oj.get('encoding')}"),
            _check("压缩后至少省 1/8",
                   oj.get("wire_bytes", 0) * 8 <= 120_000 * 7,
                   f"线上 {oj.get('wire_bytes')} / 原始 120000"),
            _check("源站完整还原，还原字节 == 120000",
                   oj.get("restored_bytes") == 120_000,
                   f"实际 {oj.get('restored_bytes')}"),
            _check("源站统计与回执一致",
                   stats["wire_bytes"].get("/accept") == oj.get("wire_bytes")
                   and stats["restored_bytes"].get("/accept") == 120_000
                   and stats["successes"].get("/accept") == 1),
            _check("同一时刻源站连接数 <= 1",
                   stats["max_concurrent_connections"] <= 1,
                   f"峰值 {stats['max_concurrent_connections']}"),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # --------------------------------------------- 2. identity：高熵样本
        print("场景 2：已压缩样本 /accept（120KB 随机字节，期望 identity 直传）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/accept", 120_000,
                              payload_kind=ARCHIVE, permission_timeout=5)
        stats = await harness.stats.snapshot()
        oj = r.origin_json or {}
        ok = [
            _check("收到且仅收到一次 100 Continue", r.continue_count == 1),
            _check("最终状态码 200", r.status_code == 200),
            _check("网关选用 identity", oj.get("encoding") == "identity",
                   f"实际 {oj.get('encoding')}"),
            _check("线上字节 == 原始 120000", oj.get("wire_bytes") == 120_000,
                   f"实际 {oj.get('wire_bytes')}"),
            _check("还原字节 == 原始 120000",
                   oj.get("restored_bytes") == 120_000),
            _check("源站统计与回执一致",
                   stats["wire_bytes"].get("/accept") == 120_000
                   and stats["restored_bytes"].get("/accept") == 120_000),
            _check("同一时刻源站连接数 <= 1",
                   stats["max_concurrent_connections"] <= 1),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # --------------------------------------------- 3. 小包试压
        print("场景 3：小包（4096B < 16KiB 试压窗口，取全包决策）")
        logs_prefix = make_payload(LOGS, 4096)
        arc_prefix = make_payload(ARCHIVE, 4096)
        ok = [
            _check("试压函数：重复日志 → gzip",
                   decide_encoding(logs_prefix) == GZIP),
            _check("试压函数：随机样本 → identity",
                   decide_encoding(arc_prefix) == IDENTITY),
        ]
        r1 = await upload_once(host, port, "/accept", 4096, payload_kind=LOGS)
        r2 = await upload_once(host, port, "/accept", 4096, payload_kind=ARCHIVE)
        ok += [
            _check("线上小日志包实际走 gzip 且还原 4096",
                   (r1.origin_json or {}).get("encoding") == "gzip"
                   and (r1.origin_json or {}).get("restored_bytes") == 4096),
            _check("线上小随机包实际走 identity",
                   (r2.origin_json or {}).get("encoding") == "identity"
                   and (r2.origin_json or {}).get("wire_bytes") == 4096),
        ]
        failures += not all(ok)

        # --------------------------------------------- 4. 换请求被拒
        print("场景 4：gzip 换请求许可阶段被拒 /reject-gzip（120KB 日志）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/reject-gzip", 120_000,
                              payload_kind=LOGS, permission_timeout=5)
        stats = await harness.stats.snapshot()
        ok = [
            _check("初步 100 已发且仅一次", r.continue_count == 1),
            _check("源站拒收响应原样转回 415", r.status_code == 415,
                   f"实际 {r.status_code}"),
            _check("正文未发往换请求（源站线上字节 0）",
                   stats["wire_bytes"].get("/reject-gzip", 0) == 0,
                   f"统计 {stats['wire_bytes']}"),
            _check("源站无成功计数",
                   stats["successes"].get("/reject-gzip", 0) == 0),
            _check("同一时刻源站连接数 <= 1",
                   stats["max_concurrent_connections"] <= 1),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # --------------------------------------------- 5. 换请求超时
        print("场景 5：gzip 换请求许可超时 /hang-gzip（网关回 504）")
        await harness.stats.reset()
        t0 = asyncio.get_event_loop().time()
        r = await upload_once(host, port, "/hang-gzip", 120_000,
                              payload_kind=LOGS, permission_timeout=5)
        elapsed = asyncio.get_event_loop().time() - t0
        stats = await harness.stats.snapshot()
        ok = [
            _check("初步 100 已发且仅一次", r.continue_count == 1),
            _check("网关回 504", r.status_code == 504, f"实际 {r.status_code}"),
            _check("正文未发往换请求（源站线上字节 0）",
                   stats["wire_bytes"].get("/hang-gzip", 0) == 0),
            _check("约在许可超时后返回（<4s）", elapsed < 4,
                   f"耗时 {elapsed:.2f}s"),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # --------------------------------------------- 6. 初步许可前拒收
        print("场景 6：源站初步许可前拒收 /reject（50KB，应一字不转）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/reject", 50_000,
                              payload_kind=ARCHIVE, permission_timeout=5)
        stats = await harness.stats.snapshot()
        ok = [
            _check("未收到 100", not r.got_100 and r.continue_count == 0),
            _check("最终状态码 403", r.status_code == 403,
                   f"实际 {r.status_code}"),
            _check("终端正文发出 0 字节", r.body_bytes_sent == 0),
            _check("源站线上正文 0 字节",
                   stats["wire_bytes"].get("/reject", 0) == 0),
        ]
        failures += not all(ok)

        # --------------------------------------------- 7. 中途拒收
        print("场景 7：源站中途拒收 /reject-mid（100KB 随机包，阈值 4096）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/reject-mid", 100_000,
                              payload_kind=ARCHIVE)
        await asyncio.sleep(0.2)
        stats = await harness.stats.snapshot()
        origin_received = stats["wire_bytes"].get("/reject-mid", 0)
        ok = [
            _check("先收到 100", r.got_100),
            _check("最终状态码 413", r.status_code == 413,
                   f"实际 {r.status_code}"),
            _check("终端未发完即中止", r.body_bytes_sent < 100_000,
                   f"已发 {r.body_bytes_sent} / 100000"),
            _check("源站只读到阈值附近字节",
                   4096 <= origin_received < 100_000,
                   f"源站实收 {origin_received}"),
        ]
        failures += not all(ok)

        # --------------------------------------------- 8. 初步许可超时
        print("场景 8：源站沉默 /hang（网关初步许可超时 1.5s，期望 504）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/hang", 30_000,
                              payload_kind=ARCHIVE, permission_timeout=5)
        stats = await harness.stats.snapshot()
        ok = [
            _check("未收到 100", not r.got_100),
            _check("网关回 504", r.status_code == 504, f"实际 {r.status_code}"),
            _check("终端正文发出 0 字节", r.body_bytes_sent == 0),
            _check("源站线上正文 0 字节",
                   stats["wire_bytes"].get("/hang", 0) == 0),
        ]
        failures += not all(ok)

        # --------------------------------------------- 9. 非法请求
        print("场景 9：非法请求直接 4xx")
        import h11

        from app.h11io import read_event, send_event

        async def bad_request(headers):
            reader, writer = await asyncio.open_connection(host, port)
            conn = h11.Connection(our_role=h11.CLIENT)
            await send_event(conn, writer, h11.Request(
                method=b"POST", target=b"/accept", headers=headers))
            event = await read_event(conn, reader, 5)
            writer.close()
            return event.status_code

        s1 = await bad_request([(b"host", b"t"), (b"content-length", b"10")])
        s2 = await bad_request([(b"host", b"t"),
                                (b"expect", b"100-continue")])
        ok = [
            _check("缺 Expect → 417", s1 == 417, f"实际 {s1}"),
            _check("缺 Content-Length → 411", s2 == 411, f"实际 {s2}"),
        ]
        failures += not all(ok)
    finally:
        await harness.stop()

    print()
    if failures:
        print(f"自测失败：{failures} 组断言未通过")
        return 1
    print("全部自测通过 ✅")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run()))
