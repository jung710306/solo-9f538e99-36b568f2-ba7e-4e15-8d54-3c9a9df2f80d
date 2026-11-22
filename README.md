# 100-continue HTTP/1.1 上传网关（Python + h11，按需 gzip）

站点终端上传诊断包时，先等源站许可再走正文，避免慢链路上白传；诊断包里既有
容易压缩的日志，也有已经压过的归档。本项目用 [h11](https://h11.readthedocs.io/)
状态机 + asyncio 实现一个 HTTP/1.1 上传网关：**用正文前 16 KiB 试压，gzip 至少
省 1/8 才启用 `Content-Encoding: gzip`，否则原样直传**，并附带本地样例源站与
FastAPI 演示面板。

## 行为约定

每条 TCP 连接只处理一次带 `Content-Length` 与 `Expect: 100-continue` 的 POST。

### 总体时序（gzip 路径多一次“换请求”）

```
终端                     网关                      源站
 │  POST + Expect 头      │  初步请求头（无正文、    │
 │  （Content-Length）    │   无 content-encoding） │
 │───────────────────────>│───────────────────────>│
 │                        │   ① 100 Continue        │
 │                        │<───────────────────────│
 │  100 Continue（仅一次） │                        │
 │<───────────────────────│                        │
 │  正文前 16KiB（小包全包）│  试压决定 gzip/identity │
 │───────────────────────>│                        │
 │                        │  identity：复用本连接直传│
 │                        │  gzip：关本连接，开换请求 │
 │                        │  （Content-Encoding:gzip,│
 │                        │   chunked, Expect）     │
 │                        │───────────────────────>│
 │                        │   ② 100（换请求许可）    │
 │                        │<───────────────────────│
 │  剩余正文分块           │  边收边（压）转          │
 │───────────────────────>│───────────────────────>│
 │                        │  完整还原后最终响应 200  │
 │  最终响应               │<───────────────────────│
 │<───────────────────────│                        │
```

### 关键规则

* **终端始终用 `Content-Length` + `Expect: 100-continue`**；网关只在收到源站
  许可后向终端发 100，且**整条连接只发一次**（gzip 换请求的第二次许可不再
  产生第二个 100）。
* **试压决策**：读取正文前 `TRIAL_BYTES`（默认 16 KiB）；正文不足该长度时
  取全包。用与线上一致的 gzip 参数压缩样本，`原始 - 压缩 >= 原始 × 1/8`
  才选 gzip，否则 `identity` 直传。空正文恒为 identity。
* **identity（省不下 1/8）**：复用已获初步许可的源站连接，按原
  `Content-Length` 流式直传，线上字节 == 还原字节。
* **gzip（至少省 1/8）**：关闭初步连接后再开新连接发“换请求”
  （`Content-Encoding: gzip` + `Transfer-Encoding: chunked` +
  `Expect: 100-continue`，附 `X-Original-Content-Length`），重新等许可。
  **同一时刻每条上传最多占用一条源站连接**（先关后开）。
* **正文只发给使用所选编码并获源站许可的请求**：
  - 换请求在许可阶段被拒收 → 把源站最终响应**原样转回**终端，正文不发往
    换请求（网关读完并丢弃终端剩余正文后关连接，避免 RST）；
  - 等换请求许可超时 → 网关回 **504 Gateway Timeout**，正文同样不发往源站；
  - 初步请求就被拒收/超时的行为与旧版一致（原响应转回 / 504，正文一字不转）。
* **两种编码都流式转发**：gzip 用 RFC 1952 流式压缩（不缓冲整条正文），
  源站流式 gunzip 并做 CRC32/ISIZE 校验，**完整还原诊断包后才计成功**；
  还原失败回 502 且不计成功。
* 源站中途拒收（`/reject-mid`）：网关立即停止读/转正文，终端无需发完 body
  就能收到最终响应。
* 连接处理完即关，不做 keep-alive 复用；非法请求（非 POST、缺 Expect、
  缺/错 Content-Length、用 Transfer-Encoding）直接回 4xx。

## 目录结构

| 路径 | 说明 |
| --- | --- |
| `app/compression.py` | 试压编码决策、流式 gzip 压缩/解压（RFC 1952，含 CRC 校验） |
| `app/h11io.py` | h11 与 asyncio 流的粘合层：事件收发、逐跳头过滤、简单响应 |
| `app/gateway.py` | 网关核心：校验、两轮许可、试压决策、identity/gzip 流式转发、换请求失败处理 |
| `app/origin.py` | 样例源站：gzip 流式还原、线上/还原字节统计、并发连接观测、各拒收/超时路径 |
| `app/rawclient.py` | h11 试传客户端：严格“先许可后正文”，生成重复日志/已压缩两类样本 |
| `app/demo.py` | FastAPI 面板（`/docs`），返回所用编码与源站还原前后字节数 |
| `app/config.py` | 环境变量配置 |
| `tests/` | pytest 端到端测试（12 个用例，含两种编码与换请求失败） |
| `scripts/selftest.py` | 交付前自测脚本（9 大场景） |
| `Dockerfile` / `docker-compose.yml` | 容器化，compose 一键起三个服务 |

## 快速开始

### docker compose（推荐）

```bash
docker compose up --build
```

| 服务 | 地址 | 用途 |
| --- | --- | --- |
| origin（样例源站） | `:8081` | 接收/拒收上传，gzip 还原，统计线上/还原字节 |
| gateway（上传网关） | `:8080` | 终端实际连接的网关 |
| demo（FastAPI） | `:8000` | 浏览器打开 <http://localhost:8000/docs> |

在 `/docs` 里调 `POST /demo/upload`：

* `payload_kind`：
  * `logs` —— 高度重复的诊断日志（容易压缩，期望网关选 **gzip**）；
  * `archive` —— 已压缩/高熵样本（省不出 1/8，期望 **identity** 直传）。
* `mode`：
  * `accept` —— 正常放行；
  * `reject` —— 源站看头后直接 403（初步许可前拒收）；
  * `reject-mid` —— 源站收到部分正文后回 413（中途拒收）；
  * `reject-gzip` —— 源站对 gzip 换请求在许可阶段回 415（换请求拒收）；
  * `hang` —— 源站沉默，初步许可超时后网关回 504；
  * `hang-gzip` —— 仅对 gzip 换请求沉默，换请求许可超时后网关回 504。

响应中重点字段：

* `result.encoding_used` —— 网关实际选用的编码（`gzip` / `identity`）；
* `result.continue_count` —— 终端收到的 100 次数（恒为 0 或 1）；
* `result.origin_wire_bytes` / `result.origin_restored_bytes` —— 源站还原
  前后的正文字节数；
* `stats_after.wire_bytes` / `stats_after.restored_bytes` —— 源站累计的
  线上字节与还原字节；`max_concurrent_connections` 验证每次上传同一时刻
  最多一条源站连接。

### 本地直接运行

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m app.origin      # :8081
.venv/bin/python -m app.gateway     # :8080
.venv/bin/python -m app.demo        # :8000，然后开 /docs
```

也可以用原生 curl 验证（curl 原生支持 Expect 100-continue）：

```bash
# 易压缩日志（重复内容）—— 网关会选 gzip
yes "2026-11-22 INFO diagnostics cpu=12% mem=38%" | head -c 200000 | \
  curl -i -X POST --data-binary @- -H "Expect: 100-continue" \
  http://localhost:8080/accept

# 已压缩/高熵样本 —— 省不出 1/8，网关 identity 直传
head -c 200000 /dev/urandom | \
  curl -i -X POST --data-binary @- -H "Expect: 100-continue" \
  http://localhost:8080/accept
```

## 自测

```bash
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest tests/ -q      # 12 个端到端用例
.venv/bin/python scripts/selftest.py      # 场景化自测，输出每条断言
```

## 关键配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `GATEWAY_HOST/PORT` | `0.0.0.0:8080` | 网关监听 |
| `ORIGIN_HOST/PORT` | `127.0.0.1:8081` | 源站地址 |
| `DEMO_HOST/PORT` | `0.0.0.0:8000` | FastAPI 面板 |
| `PERMISSION_TIMEOUT` | `10` | 等源站 100 许可的秒数（初步/换请求各一次），超时回 504 |
| `IDLE_TIMEOUT` | `30` | 连接读空闲超时 |
| `REJECT_AFTER_BYTES` | `4096` | 样例源站 `/reject-mid` 读多少字节后拒收 |
| `TRIAL_BYTES` | `16384` | 试压取样字节数（前 16 KiB，小包取全包） |
| `GZIP_LEVEL` | `6` | gzip 压缩等级 |
| `MIN_SAVING_RATIO` | `0.125` | 启用 gzip 的最小节省比例（1/8） |

## 边界与限制

* 终端侧仅支持 `Content-Length` 请求，不支持 `Transfer-Encoding: chunked`；
  gzip 换请求到源站这一跳使用 chunked（压缩后长度事先未知）；
* 每条连接一个请求，不做连接复用（`Connection: close`）；
* 试压只读前 16 KiB：前 16 KiB 不具代表性的正文可能误判，这是按需试压的
  固有取舍（可经 `TRIAL_BYTES` 调整）；
* 样例源站为演示用途，生产使用时把 `ORIGIN_HOST/PORT` 指向真实源站即可，
  网关协议逻辑无需改动（真实源站需支持 gzip 请求体与 chunked 传输）。
