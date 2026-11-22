# 高并发 LLM 网关与智能路由：4 周开发计划表与每周后端知识大纲

> 本计划按 **每天投入 2~3 小时** 设计；若时间更充裕，可按模块顺序自然压缩至 2~3 周。目标是“学完一个硬核后端知识点 → 立刻在项目里落地 → 压测验证并沉淀成面试案例”。

---

## Week 1：异步网络编程、流式代理与多协议适配

### 本周计划表

| 时间 | 核心任务 | 产出 / 验收标准 |
| :--- | :--- | :--- |
| **Day 1** | 精读 `asyncio` / ASGI / `httpx` 连接池与超时原理，搭建项目骨架与依赖 | 跑通最小 FastAPI + `lifespan` 启动与关闭 |
| **Day 2** | 编写 `mock_upstream`（支持可控 TTFT、吐字速率、随机 429/500、卡死超时） | 本地可用 `curl -N` 测通 Mock OpenAI & Mock Anthropic 流式接口 |
| **Day 3** | 实现统一 OpenAI Schema + OpenAI/DeepSeek 透传（非流式 + SSE 流式） | 统一入口 `/v1/chat/completions` 跑通非流式与流式 |
| **Day 4** | 实现 Anthropic `/v1/messages` 协议适配器与流式事件状态机转换 | 同一入口切换 Anthropic 后端，输出完全兼容 OpenAI SSE 与 `usage` |
| **Day 5** | 实现客户端断连感知（立刻取消上游流）+ 有界 `asyncio.Queue` 背压控制 | `Ctrl+C` 断连后 Mock 上游毫秒级停流；慢客户端不涨内存 |
| **Day 6-7** | 补全单元测试 + 边界测试（TTFT 超时、chunk 间 ReadTimeout）并复盘提交 | Week 1 全部验收用例通过并双端推送 |

### 本周需要学习的后端知识

1. **I/O 多路复用与事件循环**：`select / poll / epoll / kqueue` 基本原理；为什么 I/O 密集型网关用单线程 `asyncio`（+ `uvloop`）能扛住数千并发连接；同步阻塞调用如何拖垮整个 Event Loop（以及用 `asyncio.to_thread` 隔离）。
2. **HTTP 连接管理底层**：HTTP/1.1 Keep-Alive 与长连接复用、连接池核心参数（`max_connections`、`max_keepalive_connections`、`keepalive_expiry`）、短连接高并发导致 `TIME_WAIT` 占满临时端口的原因与解法。
3. **流式传输与背压（Backpressure）**：`Transfer-Encoding: chunked` 与 SSE（`text/event-stream`）帧结构；反向代理为什么会产生“假流式”（缓冲机制与 `X-Accel-Buffering: no`）；慢消费者场景下如何用有界队列 + TCP 接收窗口收紧实现背压防 OOM。
4. **超时分层治理**：为什么不能只设一个全局 Timeout，必须拆成 **建连超时（Connect）**、**连接池等待超时（Pool）**、**首字节超时（TTFT）**、**流式相邻帧空闲超时（Read Idle）**、**总超时（Total）**。
5. **ASGI 与优雅停机（Graceful Shutdown）**：`scope / receive / send` 三元组、客户端断连事件 `http.disconnect`、停机时 SSE 长连接阻塞关闭的处理方式。

---

## Week 2：高可用核心——分布式限流、熔断与故障转移

### 本周计划表

| 时间 | 核心任务 | 产出 / 验收标准 |
| :--- | :--- | :--- |
| **Day 1** | 用 Docker 拉起 Redis；手写单机内存版 Token Bucket 限流器 | 理解令牌桶填充逻辑并通过并发单测 |
| **Day 2** | 编写 **Redis + Lua** 原子脚本，实现分布式 RPM + TPM 双维度限流 | 多 Worker 并发压测下限流无竞态超卖 |
| **Day 3** | 实现 TPM **“预扣 + 流式结束后按真实 `usage` 校准”** + Redis 故障 **Fail-Open** 降级 | 停掉 Redis 后网关不崩、自动降级放行/切本地兜底 |
| **Day 4** | 手写三态熔断器（Closed / Open / Half-Open）+ 滑动时间窗错误率统计 | 注入上游 30% 故障率能自动触发 Open 并在冷却后进入 Half-Open 探测 |
| **Day 5** | 实现指数退避 + Full Jitter 重试、Fallback 备用渠道切换（严格守住“首包前可重试”边界） | 主 Provider 宕机/429 时无感切备；已吐字后报错终止不重放 |
| **Day 6-7** | 编写故障注入集成测试（429/500/超时混合场景）并复盘提交 | 故障切换成功率与限流准确度可复现验证 |

### 本周需要学习的后端知识

1. **四大经典限流算法对比**：固定窗口（临界突刺问题）、滑动窗口（日志/计数器分桶）、漏桶（恒定速率整形）、令牌桶（允许可控突刺）的适用场景与复杂度对比。
2. **Redis 并发控制与原子性**：Redis 单线程执行模型；为什么“先 `GET` 再判断再 `DECR`”在高并发下会产生 **TOCTOU 竞态超卖**；**Redis + Lua** 保证原子性的原理及编写禁忌（避免慢查询/死循环阻塞 Redis）。
3. **多进程状态隔离与一致性权衡**：`uvicorn --workers N` 多进程下内存状态不共享的问题；分布式强一致限流 vs 本地预分配批量配额（Batching）的性能权衡。
4. **熔断与降级模式**：三态熔断器状态流转；Half-Open 状态如何用锁/原子计数限制探针请求数，防止并发穿透打死刚恢复的下游；**Fail-Open（故障放行）vs Fail-Close（故障拒绝）** 的业务选型。
5. **重试风暴与退避算法**：为什么固定间隔重试或朴素指数退避会引发**惊群效应（Thundering Herd）**，**Full Jitter** 的作用；**幂等性**概念以及流式接口“首包前/首包后”的状态边界。

---

## Week 3：多级缓存、智能路由与可观测性体系

### 本周计划表

| 时间 | 核心任务 | 产出 / 验收标准 |
| :--- | :--- | :--- |
| **Day 1** | 实现 Exact Cache（规范化 Prompt Hash → Redis），处理可缓存边界（`temperature == 0` / 非 Tool Call） | 相同请求二次命中 Redis，响应延迟降到毫秒级 |
| **Day 2-3** | 实现 Semantic Cache（Embedding + 向量相似度检索 + 阈值控制 + 命中后模拟 SSE 流式回放） | 语义等价问法可命中缓存并支持流式回放 |
| **Day 4** | 实现轻量智能路由（规则/Prompt 长度/轻量分类器分级 + Least-Inflight/TTFT 动态选路） | 简单请求自动走便宜快模型，复杂推理走强模型 |
| **Day 5** | 接入 `contextvars` 全链路 `trace_id` + 结构化日志 + Prometheus 指标暴露 | `/metrics` 暴露 QPS、TTFT、TPOT、缓存命中率、Token 消耗与熔断状态 |
| **Day 6-7** | Docker Compose 接入 Prometheus + Grafana 看板，跑通端到端观测与提交 | Grafana 实时可视化 TTFT P99、路由分布与降本统计 |

### 本周需要学习的后端知识

1. **经典缓存架构与三大问题**：多级缓存（进程内 LRU + Redis）协同；**缓存穿透**（空值缓存/布隆过滤器）、**缓存击穿**（互斥锁/Singleflight 合并回源）、**缓存雪崩**（TTL 加随机抖动）的概念与解法。
2. **向量检索工程直觉**：余弦相似度计算、为什么高维向量不能暴力全表扫描（了解 **HNSW** 图索引的基本思路）、Semantic Cache 在多轮对话中的上下文污染陷阱。
3. **负载均衡与动态路由算法**：轮询（Round-Robin）、加权轮询、**最小在途连接（Least-Inflight）**、基于响应延迟的 **EWMA（指数加权移动平均）** 动态选路。
4. **可观测性三支柱（Logs / Metrics / Traces）**：结构化日志规范、`contextvars` 在异步协程中的上下文透传原理。
5. **监控指标建模（Prometheus）**：Counter / Gauge / Histogram / Summary 的本质区别；**为什么延迟分布必须用 Histogram 分桶算 P50/P95/P99，而不能用平均值**。

---

## Week 4：高并发压测、性能剖析与工程化收尾

### 本周计划表

| 时间 | 核心任务 | 产出 / 验收标准 |
| :--- | :--- | :--- |
| **Day 1-2** | 编写压测脚本（`k6` 或 `Locust`），打向 Mock Upstream 建立性能基线 | 拿到优化前的 QPS、网关附加延迟（P50/P95/P99）、RSS 内存数据 |
| **Day 3-4** | 性能剖析与调优：`orjson` 替换标准 `json`、调优 `httpx.Limits`、排查协程/连接泄漏与慢消费者内存 | 产出至少 2~3 项有数据对比的调优记录 |
| **Day 5** | 完善 `Dockerfile` 与 `docker-compose.yml`（一键拉起 Gateway + Mock + Redis + Prometheus + Grafana） | 新环境一条 `docker compose up` 全链路跑通 |
| **Day 6-7** | 绘制系统架构图、整理压测报告到 `README.md`，梳理简历亮点与面试追问清单 | 项目达到可直接放进简历、经得起深挖的交付状态 |

### 本周需要学习的后端知识

1. **性能压测方法论**：如何区分**吞吐量（QPS / Tokens/s）**、**并发连接数**与**尾延迟（P99）**；什么是**尾延迟放大效应（Tail Latency Amplification）**；为什么压测网关必须用本地 Mock 上游剥离公网和真实模型推理波动。
2. **Linux 系统与网络调优基础**：文件描述符上限（`ulimit -n`、`Too many open files` 报错成因）、TCP 半连接/全连接队列基本概念、Socket 缓冲区与 `TIME_WAIT` 观测（`lsof` / `netstat`）。
3. **Python 性能剖析与内存诊断**：用 `py-spy`（低开销火焰图）定位 Event Loop 热点阻塞，用 `tracemalloc` 排查内存增长与未关闭连接/任务泄漏。
4. **容器化与服务编排基础**：`Dockerfile` 分层缓存与镜像瘦身、`docker-compose` 网络隔离、健康检查（`healthcheck`）与启动依赖顺序控制。
