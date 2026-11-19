# Week 1 深度学习手册：Python 异步网关、SSE 流式透传与多协议适配

> 本手册将 Week 1 所需的全部底层原理、工程陷阱、协议规范与核心代码模板整理在一处，方便离线精读与边写代码边对照。

---

## 模块一：`asyncio` 核心机制与高并发网关视角

### 1. 为什么单线程事件循环能扛住高并发 LLM 代理？
LLM 网关是典型的 **I/O 密集型（I/O-bound）** 服务：一次请求 99% 以上的时间都在等待上游大模型网络回包（TTFT 几百毫秒到数秒，流式生成几秒到几十秒），CPU 消耗极低。

- **传统同步线程模型（如 `requests` + WSGI）**：一个并发连接占用一个 OS 线程（栈内存 MB 级 + 上下文切换开销），1000 并发流式长连接就会拖垮线程池。
- **`asyncio` 协程模型**：
  - 底层基于操作系统 I/O 多路复用（Linux `epoll` / macOS `kqueue`）。
  - 当协程执行 `await client.stream(...)` 或 `await resp.aiter_bytes()` 等待网络数据时，当前协程主动让出控制权，事件循环（Event Loop）立刻去调度其它就绪的协程。
  - 一个 Python 协程对象仅占用 KB 级内存，单进程即可轻松支撑数千个并发 SSE 长连接。
- **`uvloop` 加速**：使用 `uvicorn[standard]` 时会自动启用 `uvloop`（基于 C 语言 `libuv` 替换 Python 标准库纯 Python 实现的 Event Loop）和 `httptools`（C 实现的 HTTP 解析器），显著降低 I/O 调度和 HTTP 解析的 CPU 开销。

### 2. 必须掌握的四个 `asyncio` 工程原语

#### (1) 取消传播（Cancellation Propagation）——防泄漏第一准则
当下游客户端取消请求或服务端关闭时，协程会收到 `asyncio.CancelledError`。
- **致命错误**：写 `except Exception:` 时如果误捕获了某些基类，或者在 `except asyncio.CancelledError:` 后**吞掉异常而不重新 `raise`**，会导致父任务以为子任务没取消或资源清理逻辑失效。
- **正确姿势**：始终把资源释放放在 `finally` 中，捕获 `CancelledError` 做必要日志/埋点后必须 `raise`。

```python
import asyncio

async def upstream_reader(stream_resp):
    try:
        async for line in stream_resp.aiter_lines():
            yield line
    except asyncio.CancelledError:
        # 可以在这里记录“客户端提前断开”指标，但必须继续向上抛出
        raise
    finally:
        # 无论正常结束、报错还是被取消，必须关闭上游 HTTP 流，否则上游继续扣费且连接泄漏
        await stream_resp.aclose()
```

#### (2) 禁止阻塞 Event Loop（最常见的性能雪崩原因）
Event Loop 是**单线程**的。只要某个 `async def` 函数里执行了同步阻塞操作，整个进程里的所有并发请求都会瞬间卡死（TTFT 集体飙升）。

常见阻塞雷区与解法：

| 雷区操作 | 后果 | 正确写法 |
| :--- | :--- | :--- |
| 用同步 `requests` / `redis.Redis` | 整个事件循环卡死等待网络 I/O | 改用 `httpx.AsyncClient`、`redis.asyncio` |
| 大文本直接调用 `tiktoken` 编码 | CPU 占用几十毫秒，阻塞其它协程响应 | 放到线程池：`await asyncio.to_thread(enc.encode, text)` |
| 标准库 `json.loads/dumps` 处理大响应 | CPU 序列化耗时偏高 | 改用 C/Rust 实现的 `orjson` |
| 直接调用 `time.sleep()` | 挂起整个线程 | 改用 `await asyncio.sleep()` |

#### (3) 有界队列实现背压（Backpressure）
如果上游 LLM 吐字很快，而下游客户端（比如弱网移动端）读得很慢：
- **无背压做法**：把上游 chunk 不断读进内存 list 或无界 `asyncio.Queue()`，慢客户端越积越多，最终网关 **OOM（内存溢出）**。
- **有界队列做法**：使用 `asyncio.Queue(maxsize=32)` 解耦“读上游”与“写下游”。当队列满时，`await queue.put(chunk)` 会自动挂起上游读取协程，TCP 接收窗口随之收紧，自然把背压传导给上游服务端。

```python
queue: asyncio.Queue[bytes | None] = asyncio.Queue(maxsize=32)

async def produce(upstream_resp):
    try:
        async for chunk in upstream_resp.aiter_bytes():
            await queue.put(chunk)  # 队列满 32 个块时自动暂停读取上游，实现背压
    finally:
        await queue.put(None)       # 发送结束哨兵
```

#### (4) `contextvars` 异步上下文传递
多线程时代常用 `threading.local()` 存 `trace_id`，但在 `asyncio` 里成百上千个请求跑在同一个线程内，`threading.local()` 会互相覆盖。必须使用标准库 `contextvars.ContextVar`——每个 `asyncio.Task` 创建时会自动拷贝当前上下文，协程间切换完全隔离。

```python
from contextvars import ContextVar

trace_id_var: ContextVar[str] = ContextVar("trace_id", default="-")

# 在请求中间件中设置
token = trace_id_var.set(req_trace_id)
try:
    ...
finally:
    trace_id_var.reset(token)
```

---

## 模块二：FastAPI + Uvicorn 生命周期与并发架构

### 1. ASGI 协议如何处理流式请求？
FastAPI 底层基于 Starlette，运行在 ASGI（Asynchronous Server Gateway Interface）服务器（如 Uvicorn）之上。每个 HTTP 请求对应一个异步函数调用 `app(scope, receive, send)`：
- `scope`：请求元数据（HTTP 方法、路径、Header、客户端地址）。
- `receive`：异步可调用对象，用于读取请求体，以及**感知客户端断开事件**（`{"type": "http.disconnect"}`）。
- `send`：异步可调用对象，每次 `yield` 一个 SSE 块，FastAPI 的 `StreamingResponse` 就会调用一次 `await send({"type": "http.response.body", "body": chunk, "more_body": True})`，直到最后发送 `more_body: False` 结束响应。

### 2. 用 `lifespan` 管理全局单例连接池（严禁每请求新建 `AsyncClient`）
每次新建 `httpx.AsyncClient()` 都会创建一套新的 TCP 连接池和 SSL 上下文：
1. 每次请求都要重新走 TCP 三次握手 + TLS 握手（白白增加 50~150ms 首字延迟）。
2. 高并发下大量短连接关闭会进入 `TIME_WAIT` 状态，耗尽本机临时端口（Ephemeral Ports）。

**正确做法**：通过 FastAPI 的 `lifespan` 在服务启动时创建全局单例客户端，在服务退出时统一关闭。

```python
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI

@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动阶段：初始化全局连接池
    limits = httpx.Limits(
        max_connections=500,           # 最大并发连接总数（含活跃+空闲）
        max_keepalive_connections=100, # 保活空闲连接上限
        keepalive_expiry=30.0,         # 空闲连接保留秒数
    )
    timeout = httpx.Timeout(
        connect=5.0,   # TCP + TLS 建连超时
        read=30.0,     # 流式场景核心：两个相邻 chunk 之间的最大静默间隔！
        write=10.0,    # 发送请求体超时
        pool=5.0,      # 连接池满时等待空闲连接的超时
    )
    app.state.http_client = httpx.AsyncClient(
        limits=limits,
        timeout=timeout,
        http2=False, # 视上游支持情况决定；多数 LLM API HTTP/1.1 连接池已足够稳定
    )
    yield
    # 关闭阶段：优雅释放连接池
    await app.state.http_client.aclose()

app = FastAPI(lifespan=lifespan)
```

### 3. 多 Worker 进程模型与状态隔离陷阱
- 单核 Python 进程受 GIL 限制，生产环境通常会用 `uvicorn app.main:app --workers 4` 拉起多个独立进程。
- **关键认知**：4 个 Worker 是 4 个完全独立的 OS 进程，**进程内全局变量（内存限流器、内存熔断器、内存缓存）互不共享**。如果单进程限流 100 RPM，4 个 Worker 就会变成实际放行 400 RPM。这也是 Week 2 必须把共享状态放到 Redis 的根本原因。

### 4. Graceful Shutdown 与长连接阻塞问题
当按 `Ctrl+C` 或向 Uvicorn 发送 `SIGTERM` 准备优雅停机时，Uvicorn 会等待所有活跃 HTTP 请求处理完再触发 `lifespan` 关闭。如果有客户端一直挂着未关闭的 SSE 流，停机就会被长期阻塞。
- **工程对策**：
  1. 启动参数显式设置 `--timeout-graceful-shutdown 10`（超过 10 秒强制回收）。
  2. 在流式循环中监听关闭信号与客户端断连，主动终止空转长连接。

---

## 模块三：`httpx` 流式代理与超时控制细节

### 1. 流式响应中 `Timeout` 的真实语义（高频面试坑）
很多人误以为 `httpx.Timeout(read=10.0)` 代表“整个请求必须在 10 秒内完成”。**这是错的**。

在 `httpx` 中：
- `read=10.0` 指的是 **“在读取两个相邻数据包（chunk）之间，socket 最长允许静默 10 秒”**。
- 只要上游大模型每隔 0.5 秒吐出一个 token，哪怕整段回答生成了 2 分钟，也不会触发 `ReadTimeout`。
- 相反，如果上游卡死（比如模型推理队列阻塞），超过 `read` 秒数没有收到任何字节，就会立刻抛出 `httpx.ReadTimeout`，避免协程永久挂起。

### 2. 如何实现独立的“首字超时（TTFT Timeout）”与“端到端总超时”？
仅靠 `httpx.Timeout` 无法单独限制“从发出请求到收到第一个 token 最多等几秒”或“整个生成最多持续几分钟”。在网关中需要结合 `asyncio.wait_for`（Python 3.11+ 也可用 `asyncio.timeout`）分级控制：
- **建连 + 首字节（TTFT）阶段**：使用较紧的超时（例如 `connect=5s`，等待拿到首包/响应头不超过 `15s`）。
- **流式吐字阶段**：依靠 `httpx` 的 chunk 间 `read` 超时（如 `20s`）防卡死，外层用总超时（如 `180s`）防止恶意超长占坑。

### 3. `client.stream()` 的手动生命周期管理
在 FastAPI 返回 `StreamingResponse` 时，**不能**把 `async with client.stream(...)` 写在端点函数体里就返回——因为函数一 `return`，`async with` 退出，上游连接在还没开始读取时就被关掉了！

必须采用以下两种写法之一：
- **方式 A（推荐）**：把 `async with client.stream(...)` 放进返回给 `StreamingResponse` 的 `async generator` **内部**。
- **方式 B**：手动调用 `req = client.build_request(...)` + `resp = await client.send(req, stream=True)`，并在生成器的 `finally` 中调用 `await resp.aclose()`。

```python
async def proxy_sse_generator(client: httpx.AsyncClient, request: Request, payload: dict):
    req = client.build_request("POST", UPSTREAM_URL, json=payload, headers=HEADERS)
    resp = await client.send(req, stream=True)
    try:
        if resp.status_code != 200:
            error_body = await resp.aread()
            # 首包前报错：转为统一错误格式返回（Week 2 可在此处触发重试/Fallback）
            yield f"data: {error_body.decode('utf-8', errors='replace')}\n\n"
            return

        async for line in resp.aiter_lines():
            # 检查客户端是否已断开
            if await request.is_disconnected():
                break
            if not line:
                continue
            yield f"{line}\n\n"
    except asyncio.CancelledError:
        raise
    finally:
        await resp.aclose()
```

> **进阶优化**：`request.is_disconnected()` 在循环等待上游 `aiter_lines()` 阻塞期间**不会主动唤醒**。如果上游沉默 10 秒才吐一个字，而客户端第 1 秒就断开了，单纯靠循环内检查要等 10 秒才会察觉。
> **更彻底的做法**是同时起一个轻量级断连监听 Task（或使用 `asyncio.wait(..., return_when=FIRST_COMPLETED)`），一旦客户端断开立即 `cancel` 上游读取 Task！

---

## 模块四：SSE 协议规范与“假流式”排查

### 1. SSE（Server-Sent Events）线缆格式
SSE 不是 WebSocket，它就是普通的 HTTP/1.1（或 HTTP/2）长响应，关键规范如下：
- **响应头**：
  - `Content-Type: text/event-stream; charset=utf-8`
  - `Cache-Control: no-cache`（禁止浏览器或 CDN 缓存）
  - `Connection: keep-alive`
  - `X-Accel-Buffering: no`（**极重要**：告诉 Nginx 等反向代理不要缓冲响应体，收到一个 chunk 立刻转发一个）
- **消息帧格式**：
  - 每条事件由若干 `field: value\n` 组成，**必须以空行 `\n\n`（连续两个换行）作为一条完整事件的结束标志**。
  - 常见字段：
    - `data: <payload>\n\n`（OpenAI 只用 `data:`，不使用 `event:`）
    - `event: <event_name>\n` + `data: <payload>\n\n`（Anthropic 会同时使用 `event:` 和 `data:`）
    - `: <comment>\n\n`（以冒号开头的行是注释，常用于发送心跳 `: ping\n\n`，避免中间网关因连接长时间无数据而断开 TCP）

### 2. 常见“假流式”排查清单
如果客户端感觉半天没字，最后一次性吐出全部内容，按顺序检查：
1. 代理代码中是否不小心调用了 `await resp.aread()` 或 `list` 收集所有 chunk 后才返回。
2. `yield` 输出的每一帧末尾是否漏掉了 `\n\n`（只有一个 `\n` 会导致客户端缓冲等待下一行）。
3. 响应头是否带了 `X-Accel-Buffering: no`。
4. 测试时用 `curl -N`（`--no-buffer`），因为 `curl` 默认也会对小输出做缓冲。

---

## 模块五：多协议统一适配（OpenAI ↔ Anthropic）

对外暴露统一 **OpenAI Chat Completions** 格式，对内适配 **Anthropic Messages API** 是 Week 1 最核心的协议转换逻辑。

### 1. 请求侧映射对照表

| 维度 | OpenAI `/v1/chat/completions` | Anthropic `/v1/messages` | 适配层转换规则 |
| :--- | :--- | :--- | :--- |
| **认证 Header** | `Authorization: Bearer <key>` | `x-api-key: <key>`<br>`anthropic-version: 2023-06-01` | 从网关配置读取目标 Provider 密钥并替换请求头 |
| **System Prompt** | 混在 `messages` 列表中：<br>`{"role": "system", "content": "..."}` | **独立顶层字段** `system: "..."`<br>（`messages` 中只允许 `user`/`assistant`） | 抽取所有 `role == "system"` 消息拼接为顶层 `system`，其余保留在 `messages` |
| **`max_tokens`** | 可选（不传默认模型上限） | **必填整数** | 若入站未传 `max_tokens`，适配器需自动补默认值（如 `4096`） |
| **`stop` 参数** | `stop: ["\n"]` 或字符串 | `stop_sequences: ["\n"]` | 字段重命名，若为单字符串则包装为数组 |
| **流式 Usage 统计** | 默认流式不返回 `usage`，需传：<br>`stream_options: {"include_usage": true}` | 流式默认自带 `usage`（分布在不同事件中） | 转发 OpenAI 系上游时自动注入 `stream_options`（若下游没传） |

### 2. OpenAI 流式 SSE 真实报文结构（网关输出标准）

开启 `stream: true` 且包含 `usage` 时，标准事件序列如下：

```text
data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1715044805,"model":"gpt-4o","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}],"usage":null}

data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1715044805,"model":"gpt-4o","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}

data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1715044805,"model":"gpt-4o","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":null}

data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1715044805,"model":"gpt-4o","choices":[],"usage":{"prompt_tokens":15,"completion_tokens":28,"total_tokens":43}}

data: [DONE]
```

> **注意点**：最后一个携带 `usage` 的 chunk 中，`choices` 是空数组 `[]`，千万不要写 `chunk["choices"][0]` 导致 `IndexError`；最后必须以 `data: [DONE]\n\n` 收尾。

### 3. Anthropic 流式 SSE 真实报文结构（上游输入）

```text
event: message_start
data: {"type":"message_start","message":{"id":"msg_01XFD","type":"message","role":"assistant","content":[],"model":"claude-3-5-sonnet-20241022","stop_reason":null,"usage":{"input_tokens":15,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"你好"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":24}}

event: message_stop
data: {"type":"message_stop"}
```

### 4. Anthropic → OpenAI 流式转换状态机

因为 Anthropic 把 `input_tokens` 放在开头的 `message_start`，而把最终 `output_tokens` 放在结尾的 `message_delta`，适配器必须在**单个请求生命周期内维护一个小状态机**：

| Anthropic 事件 | 需要提取的信息 | 转换后的 OpenAI SSE 输出 |
| :--- | :--- | :--- |
| `message_start` | 记录 `msg_id`、`model`、`input_tokens` | 发送首个 chunk：`delta: {"role": "assistant", "content": ""}` |
| `content_block_delta` (`text_delta`) | 提取 `delta.text` | 发送内容 chunk：`delta: {"content": text}` |
| `message_delta` | 映射 `stop_reason`（如 `end_turn` -> `stop`、`max_tokens` -> `length`）；更新累计 `output_tokens` | 发送结束原因 chunk：`delta: {}, finish_reason: mapped_reason` |
| `message_stop` | 汇总 `input_tokens` + `output_tokens` | 若客户端开启 `include_usage`，先发一条 `choices: [], usage: {...}`，最后发送 `data: [DONE]\n\n` |

#### `stop_reason` 映射参考
- `"end_turn"` / `"stop_sequence"` → `"stop"`
- `"max_tokens"` → `"length"`
- `"tool_use"` → `"tool_calls"`

---

## 模块六：Week 1 动手实践与自测验收清单

开发顺序建议：**先写 `mock_upstream/server.py`（模拟 OpenAI 和 Anthropic 两种上游），再写网关本体**，这样完全不花 API 费用也能把边界条件测透。

### Mock Upstream 需要支持的模拟能力
1. **可控首字延迟（TTFT）**：比如通过请求头 `X-Mock-TTFT-Ms: 500` 模拟上游思考延迟。
2. **可控吐字速度**：通过 `X-Mock-Chunk-Interval-Ms: 50` 模拟慢速流式生成。
3. **异常注入**：模拟中途卡死（触发网关 `ReadTimeout`）、返回 `429` / `500`、中途断流。
4. **日志打印**：上游每吐出一个 chunk 打印一行日志——**这是验证“客户端断开后上游是否立刻停止生成”最直观的方法**。

### Week 1 验收测试清单（全部打钩才算过关）

- [ ] **非流式双协议测试**：同一个 `/v1/chat/completions` 接口，传入 `model="deepseek-chat"` 和 `model="claude-3-5-sonnet"` 均返回标准 OpenAI JSON 结构。
- [ ] **流式逐字透传测试**：用 `curl -N http://localhost:8000/v1/chat/completions ...` 肉眼确认逐字输出、无攒批卡顿，且末尾包含 `[DONE]`。
- [ ] **客户端断连防泄漏测试**：发起一个长生成流式请求，1 秒后在终端按 `Ctrl+C` 强行断开；观察网关日志和 Mock Upstream 日志，确认上游生成任务在毫秒级内中止，连接数归零。
- [ ] **TTFT / ReadTimeout 测试**：让 Mock Upstream 在吐出 3 个字后故意 sleep 超过网关 `read` 超时阈值，验证网关能及时中断并释放连接，而不是一直挂死协程。
- [ ] **慢消费者背压测试**：写一个测试客户端每读一个 chunk 就 `sleep(0.5)`，发送大批量 chunk，观察网关进程 RSS 内存保持平稳不飙升。
