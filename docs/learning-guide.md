# 高并发 LLM 网关与智能路由（Python 版）开发计划与学习指南

本文档整合了 **Python 版 AI Gateway** 的技术栈选型、四周开发计划、非 Agent 核心后端知识清单，以及按阶段匹配的一手学习资料网址，方便在项目推进过程中随时对照查阅。

---

## 一、技术栈选型与项目结构

### 1. 核心技术栈

| 模块 | 推荐选型 | 核心作用与面试亮点 |
| :--- | :--- | :--- |
| **Web / ASGI 服务** | `FastAPI` + `uvicorn[standard]`（`uvloop` + `httptools`） | 基于 `libuv` 的事件循环提升异步 I/O 吞吐；遵循 ASGI 协议原生支持流式响应 |
| **异步 HTTP 客户端** | `httpx.AsyncClient` | 在 `lifespan` 中维护全局单例连接池，显式配置 `Limits` 与分阶段 `Timeout`，使用 `client.stream()` 零缓冲分块读取 |
| **序列化与校验** | `pydantic` v2 + `orjson` | 校验统一入站/出站 Schema；用 `orjson` 加速高频 SSE Chunk 的解析与序列化 |
| **分布式限流与缓存** | `redis.asyncio` + Lua 脚本 | 解决 Uvicorn 多 Worker 进程内存状态隔离问题，原子化执行 RPM/TPM 限流 |
| **分词与语义缓存** | `tiktoken` + 轻量 Embedding / 向量检索（Redis Vector / FAISS） | 本地估算输入输出 Token；实现精确缓存与语义相似度缓存 |
| **可观测性** | `prometheus-client` + `structlog` + `contextvars` | `contextvars` 在协程切换间安全透传 `trace_id`；Prometheus 分桶统计 TTFT/TPOT/P99 |
| **压测工具** | `k6` / `Locust` | 配合本地 Mock Upstream 进行高并发 SSE 连接压测与慢消费者背压验证 |

### 2. 推荐目录结构

```text
LLMharness/
├── docs/
│   └── learning-guide.md       # 本学习与开发指南
├── app/
│   ├── main.py                 # FastAPI 入口 & lifespan（管理全局 httpx 连接池、Redis 连接）
│   ├── config.py               # 网关配置、Provider 密钥与模型路由表
│   ├── schemas/
│   │   └── openai.py           # 统一的 OpenAI ChatCompletion 请求/响应/SSE Chunk 模型
│   ├── providers/
│   │   ├── base.py             # AbstractProvider 接口（send / stream / health）
│   │   ├── openai_compat.py    # OpenAI / DeepSeek 适配器
│   │   └── anthropic.py        # Anthropic /v1/messages 协议与流式事件转换器
│   ├── resilience/
│   │   ├── rate_limiter.py     # 内存 Token Bucket + Redis Lua RPM/TPM 双维限流（预扣与校准）
│   │   ├── circuit_breaker.py  # 手写三态熔断器（Closed / Open / Half-Open）
│   │   └── retry.py            # 指数退避 + Full Jitter & 首包前 Fallback 逻辑
│   ├── routing/
│   │   └── router.py           # 规则/长度/轻量分类器路由 + 健康度加权选路
│   ├── cache/
│   │   ├── exact_cache.py      # 精确缓存
│   │   └── semantic_cache.py   # 向量语义缓存 + 流式回放
│   └── observability/
│       ├── metrics.py          # Prometheus 指标（TTFT, TPOT, QPS, Token 统计）
│       └── logging.py          # contextvars trace_id + 结构化日志
├── mock_upstream/
│   └── server.py               # 可控 TTFT 延迟、流式吐字速率、故障注入的 Mock 上游服务
├── tests/                      # 单元 + 故障注入 + 断连/背压测试
├── scripts/
│   └── loadtest.py             # 异步并发压测脚本（统计 TTFT/TPOT/P99/RSS 内存）
└── docker-compose.yml          # Redis + Prometheus + Grafana
```

---

## 二、4 周开发计划表（Milestone 驱动）

### Week 1：核心异步代理与多协议适配（MVP 跑通）
- **核心任务**：
  1. 定义内部统一的 Canonical Request/Response Schema，对外暴露标准 OpenAI `/v1/chat/completions`。
  2. 实现 Provider Adapter 模式，适配 OpenAI/DeepSeek 与 Anthropic `/v1/messages`（处理 `system` 顶层字段、流式事件格式差异、`stream_options.include_usage`）。
  3. 实现 **SSE 流式透传与客户端断连感知**：客户端断开连接时通过 `CancelledError` / `request.is_disconnected()` 立即关闭上游流，防止继续扣费与资源泄漏。
  4. 搭建 **Mock Upstream Server**：模拟可控的首字延迟（TTFT）、吐字速率及随机 `429/500` 错误。
- **验收标准**：`curl -N` 请求同一网关入口，后端切换不同 Provider 均能稳定返回符合 OpenAI 规范的非流式与流式响应（含 `[DONE]` 与 `usage`）。

### Week 2：限流、熔断与高可用防线（后端硬核亮点）
- **核心任务**：
  1. **双维度限流（RPM + TPM）**：先实现单机内存 Token Bucket，再升级为 **Redis + Lua** 原子脚本；实现 TPM 的**“请求前预扣 + 流式结束后按真实 `usage` 校准”**。
  2. **手写三态熔断器（Closed / Open / Half-Open）**：基于滑动时间窗统计失败率与 `429` 比例，Half-Open 阶段控制探针并发，防止并发穿透。
  3. **重试与 Fallback**：实现指数退避 + Full Jitter；区分可重试错误（`429/502/503/超时`）与不可重试错误（`400/401`）；守住**流式边界**（首包未发出前可无感重试/切备，发出首包后不再重放）。
- **验收标准**：向 Mock Upstream 注入 30% 错误或限流，网关自动熔断并无缝切换至备用 Provider；高并发压测下 Redis 限流无竞态超卖。

### Week 3：智能路由、两级缓存与可观测性
- **核心任务**：
  1. **Exact Cache & Semantic Cache**：规范化请求 Hash 缓存（针对 `temperature == 0` 等可缓存请求）；基于 Embedding + 向量检索实现语义缓存，支持命中后的模拟流式回放。
  2. **轻量智能路由（Router）**：实现基于 Prompt 长度/关键词/轻量分类器的分级路由（简单请求走小模型，复杂推理走大模型），支持结合实时 TTFT/健康度做动态选路。
  3. **可观测性**：全链路 `trace_id`（`contextvars`）、结构化 JSON 日志、Prometheus 指标暴露（QPS、TTFT、TPOT、缓存命中率、Token 消耗统计）。
- **验收标准**：Grafana 面板可实时观测各 Provider 的 TTFT 分布、熔断状态及缓存命中带来的成本节省。

### Week 4：压测调优、背压验证与工程收尾
- **核心任务**：
  1. **可控压测（打向 Mock Upstream）**：分别压测短文本高 QPS 与 1000+ 并发长流式 SSE 连接，采集网关自身附加延迟（P50/P95/P99）、RSS 内存峰值与协程数。
  2. **背压与内存优化**：模拟“慢消费者”客户端，使用有界 `asyncio.Queue(maxsize=N)` 验证内存不会无界膨胀；调优 `httpx.Limits` 连接池与 `orjson` 序列化开销。
  3. **工程化收尾**：`docker-compose.yml` 一键拉起 Redis + Prometheus + Grafana，整理架构图与压测前后对比数据用于简历和面试。
- **验收标准**：产出量化的压测对比报告与常见故障排查记录。

---

## 三、除 Agent 外需要补齐的核心知识清单

### 1. 网络协议与流式传输底层
- **HTTP 连接模型**：HTTP/1.1 Keep-Alive、连接池复用参数、大量短连接导致 `TIME_WAIT` 端口耗尽的成因与解法、HTTP/2 多路复用。
- **SSE 与 Chunked 传输**：`text/event-stream` 帧格式、`Transfer-Encoding: chunked`、为什么代理层不能默认缓冲（需及时 `Flush` 并注意 `X-Accel-Buffering: no`）。
- **背压（Backpressure）**：慢消费者场景下数据积压在哪一层，如何通过有界缓冲队列将下游压力传导至上游读取端或触发超时断开。
- **精细化超时治理**：拆解 **建连超时（Connect）**、**首字节超时（TTFT）**、**Chunk 间空闲读超时（Read Idle）** 与 **池等待超时（Pool）**。

### 2. Python 高并发运行时深水区
- **ASGI 与多 Worker 状态隔离**：理解 ASGI `scope / receive / send` 模型；明确 `uvicorn --workers N` 多进程模式下进程内存不共享，因此控制面限流/熔断状态必须下沉到 Redis。
- **流式取消传播与防泄漏**：`StreamingResponse` 内异步生成器捕获 `asyncio.CancelledError` / `GeneratorExit`，配合 `try...finally` 强制 `aclose()` 上游流。
- **避免阻塞 Event Loop**：将同步 CPU 密集任务（大文本 `tiktoken` 分词、本地 Embedding 推理、超大 JSON 解析）放到 `asyncio.to_thread()` 或独立进程中执行，防止卡死所有并发请求。
- **`contextvars` 上下文传递**：在协程异步切换中安全传递 `trace_id` 与租户上下文（替代线程局部存储 `threading.local`）。

### 3. 分布式稳定性经典算法
- **限流算法对比**：固定窗口（临界突刺）、滑动窗口、漏桶（平滑整形）、令牌桶（允许可控突发）；理解 Redis + Lua 如何解决“读-算-写”并发竞态（TOCTOU）。
- **熔断与退避**：滑动窗口环形计数、Half-Open 并发探针放行控制、Exponential Backoff + Full Jitter 打散重试风暴的数学原理。
- **Fail-Open 原则**：当限流依赖组件（如 Redis）自身故障时，如何优雅降级为本地兜底限流或直接放行，避免限流器变成单点故障。

### 4. LLM 网关领域工程细节
- **异构协议映射**：OpenAI Chat Completions 与 Anthropic Messages 在请求结构（`system` 字段）、流式事件类型（`content_block_delta` / `message_delta`）、Tool Calls 增量拼接及 `usage` 统计时机上的差异。
- **LLM 核心性能指标**：严格区分 **TTFT（首 Token 延迟）**、**TPOT / ITL（每输出 Token 耗时）** 与 **E2E Latency**。
- **TPM 预扣与校准**：流式场景下请求开始前无法得知最终输出 Token 数，需先按 `max_tokens` 或估算值预扣，流式结束（或中断）后再多退少补。
- **Semantic Cache 边界**：多轮对话不能只对最后一条消息做向量检索（存在上下文指代问题）；非确定性请求（`temperature > 0`）或含 Tool Call 请求的缓存绕过策略。

---

## 四、学习资料与网址汇总（按阶段配套）

### 1. Python 异步、FastAPI 与 HTTP 流式底层（Week 1 必看）
- **Python `asyncio` 官方文档**（重点看 Tasks/Cancellation、Queues、`to_thread`）  
  https://docs.python.org/3/library/asyncio.html
- **FastAPI Lifespan（管理全局 `httpx` / Redis 连接池）**  
  https://fastapi.tiangolo.com/advanced/events/
- **FastAPI StreamingResponse（流式响应与断连处理）**  
  https://fastapi.tiangolo.com/advanced/custom-response/#streamingresponse
- **HTTPX 异步用法**  
  https://www.python-httpx.org/async/
- **HTTPX 超时机制（重点理解流式 `read` 超时的真实语义）**  
  https://www.python-httpx.org/advanced/timeouts/
- **HTTPX 连接池限制（`Limits`）**  
  https://www.python-httpx.org/advanced/resource-limits/
- **MDN Server-Sent Events (SSE) 规范**  
  https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events

### 2. LLM 协议规范与分词（Week 1 - 2 对照）
- **OpenAI Streaming API 官方指南**  
  https://platform.openai.com/docs/guides/streaming-responses
- **Anthropic Streaming Messages 官方文档**  
  https://docs.anthropic.com/en/docs/build-with-claude/streaming
- **OpenAI `tiktoken` 仓库（本地 BPE 分词与 Token 估算）**  
  https://github.com/openai/tiktoken

### 3. 限流、熔断与高可用经典工程文章（Week 2 必看）
- **AWS 架构博客：Exponential Backoff And Jitter（Marc Brooker）**  
  https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
- **Stripe 工程博客：Scaling your API with rate limiters（令牌桶、并发限流、Load Shedder 与 Fail-Open）**  
  https://stripe.com/blog/rate-limiters
- **Martin Fowler：CircuitBreaker（三态熔断器经典设计）**  
  https://martinfowler.com/bliki/CircuitBreaker.html
- **Redis 官方 Lua 脚本教程（原子化分布式限流必看）**  
  https://redis.io/docs/latest/develop/programmability/eval-intro/

### 4. 开源 AI 网关、智能路由与语义缓存源码参考（Week 1 - 3 精读对应模块）
- **LiteLLM**（重点看多 Provider 协议转换、Router Cooldown 与 Fallback）  
  https://github.com/BerriAI/litellm
- **Portkey AI Gateway**（重点看统一网关配置与 Retry/Fallback/Loadbalance 编排）  
  https://github.com/Portkey-AI/gateway
- **One API**（重点看多渠道 Key 池、Quota 预扣与流式转码思路）  
  https://github.com/songquanpeng/one-api
- **RouteLLM**（重点看大小模型分级路由与成本-质量权衡）  
  https://github.com/lm-sys/RouteLLM
- **GPTCache**（重点看 Embedding -> 向量检索 -> 阈值判定 -> 缓存回放流水线）  
  https://github.com/zilliztech/GPTCache

### 5. 监控指标、压测工具与底层书籍（Week 4 必看 + 面试深挖）
- **Prometheus Histogram 分桶实践（统计 TTFT / TPOT P99 原理）**  
  https://prometheus.io/docs/practices/histograms/
- **Grafana k6 官网（高并发 HTTP/SSE 压测）**  
  https://k6.io/
- **Locust 官网（Python 自定义异步压测脚本）**  
  https://locust.io/
- **推荐精读章节（无需通读全书）**：
  - 《流畅的 Python（第 2 版）》第 21 章 *Asynchronous Programming*（吃透 `asyncio` 与异步生成器）
  - 《数据密集型应用系统设计（DDIA）》第 1 章（尾延迟放大效应）与第 8 章（分布式超时与网络不可靠）
  - 《HTTP 权威指南》连接管理（Keep-Alive、`TIME_WAIT`）与分块传输编码（Chunked Encoding）章节

---

## 五、推荐推进节奏

1. **先读核心三篇**：`FastAPI Lifespan` + `HTTPX Streaming/Timeout` + `MDN SSE`（约 1.5 小时）。
2. **立即写代码**：先搭建 `mock_upstream` 与最简网关透传，用 `curl -N` 和强行断连亲手验证连接池复用与上游流关闭。
3. **边迭代边啃理论**：进入 Week 2 前再读 AWS Jitter、Stripe Rate Limiters 与 Redis Lua，把代码里的每一个参数和边界条件直接变成面试时的实战案例。
