# LLMGatewayHarness 项目整体工程计划表

> 本文档是项目的**工程执行总表**（跟踪每个阶段的具体代码模块、接口职责、测试验收与完成进度）。每完成一项即勾选 `[x]`，并同步提交至 GitHub 与 Gitee。

---

## 整体架构演进路线

```text
Client (OpenAI SDK / curl)
   │
   ▼
[Phase 1] FastAPI 网关入口 + TraceID + 统一 Schema + OpenAI/Anthropic 适配 + SSE 背压与断连取消
   │
   ▼
[Phase 2] Resilience 层：RPM/TPM 双维限流 (Redis Lua) → 熔断器 (3态) → 退避重试 & 首包前 Fallback
   │
   ▼
[Phase 3] 降本与观测层：Exact/Semantic Cache → 智能分级路由 (Rule/Classifier + EWMA) → Prometheus/Grafana
   │
   ▼
[Phase 4] 工程化与压测：k6/Locust 压测基线 → py-spy/tracemalloc 调优 → Docker Compose 全栈一键部署
```

---

## Phase 1：异步代理底座与多协议流式透传（Week 1）

**目标**：跑通零成本本地联调闭环，确保高并发异步 I/O、连接池复用、双协议流式转换、断连止损与背压控制全部经受住自动化测试验证。

### 1.1 已完成基建
- [x] 项目工程配置（`pyproject.toml`、`requirements.txt`、`.env.example`、`docker-compose.yml`）
- [x] 全局配置与分层超时参数（`app/config.py`）
- [x] `contextvars` 异步 `trace_id` 透传（`app/observability/context.py`）
- [x] 统一 OpenAI Chat Completions Schema（`app/schemas/openai.py`）
- [x] OpenAI/DeepSeek 适配器与 Anthropic `/v1/messages` 流式状态机适配器（`app/providers/`）
- [x] FastAPI `lifespan` 单例 `httpx.AsyncClient`、有界 `asyncio.Queue` 背压、客户端断连监听（`app/main.py`）
- [x] 本地可控延迟/故障注入 Mock Upstream（`mock_upstream/server.py`）

### 1.2 本地实现与验收
- [x] **P1-1 本地环境与依赖验证**：创建 `.venv`、安装依赖、跑通 `pytest` 与本地双服务联调
- [x] **P1-2 首包前错误处理增强**：重构 `stream_chat_completion` 握手阶段，确保上游返回非 200（如 429/500）或 TTFT 超时在**发给客户端首帧之前**抛出 `UpstreamError`/`TimeoutError`，为 Phase 2 的重试与 Fallback 留出干净钩子
- [x] **P1-3 完整端到端集成测试（`tests/test_e2e_streaming.py`）**：
  - [x] OpenAI & Anthropic 非流式 / 流式输出格式校验（含 `usage` 与 `[DONE]`）
  - [x] 注入 `X-Mock-Stall-After` 验证 chunk 间 `ReadTimeout`
  - [x] 模拟客户端中途断连，验证上游流及时取消不泄漏连接
  - [x] 模拟慢消费者客户端，验证有界队列背压生效

**Phase 1 验收里程碑**：所有单测与 E2E 测试 100% 通过，`curl -N` 切换 `gpt-*` 与 `claude-*` 均可稳定逐字输出。

---

## Phase 2：高可用核心——限流、熔断与故障转移（Week 2）

**目标**：构建传统后端面试最硬核的分布式稳定性防线，彻底解决多 Worker 状态隔离与上游抖动问题。

- [x] **P2-1 单机 + 分布式双维度限流（`app/resilience/rate_limiter.py`）**
  - [x] 抽象 `RateLimiter` 接口（通过 API Key 或 Bearer 识别租户，同租户共享配额）
  - [x] 实现内存版 Token Bucket（本地兜底与单测对比）
  - [x] 编写 **Redis + Lua** 原子脚本实现分布式 **RPM + TPM** 双维限流
  - [x] 接入 `tiktoken`（通过 `asyncio.to_thread` 防阻塞）实现 **TPM 预扣 + 流式结束或中断后按 `usage` 或已转发内容校准**
  - [x] 实现 Redis 异常时的 **Fail-Open** 优雅降级策略与标准 `429` + `Retry-After` 响应头
- [x] **P2-2 手写三态熔断器（`app/resilience/circuit_breaker.py`）**
  - [x] 实现 Closed / Open / Half-Open 状态机（基于滑动时间窗统计 5xx / 429 / 超时错误率）
  - [x] Half-Open 状态限制并发探针数（防止恢复瞬间并发穿透）
  - [x] 暴露各 Provider 实时健康状态供 Router 与指标采集使用
- [x] **P2-3 退避重试与 Fallback 链（`app/resilience/retry.py`）**
  - [x] 区分可重试错误（`429 / 502 / 503 / 504 / Timeout`）与不可重试错误（`400 / 401 / 403`）
  - [x] 实现 **Exponential Backoff + Full Jitter** 防止惊群效应
  - [x] 支持主备 Provider Fallback 链配置，严格保证**仅首包前可无感切换**，已输出 chunk 后不再重放
- [x] **P2-4 故障注入与并发竞态测试（`tests/test_resilience.py`）**
  - [x] Docker 启动 Redis，高并发压测验证 Lua 限流无超卖
  - [x] 注入 30% 上游错误，验证自动熔断 → Fallback 切备 → 冷却后 Half-Open 恢复全流程

**Phase 2 验收结果。** Docker Redis 与不可达 Redis 场景均通过。100 次并发请求中有 30 次携带主路由 503 故障条件，客户端成功率为 100%。参见 [Phase 2 详细计划](phase2-plan.md)。

---

## Phase 3：降本增效——多级缓存、智能路由与可观测性（Week 3）

**目标**：体现 AI Gateway 区别于通用反向代理的业务降本能力与网关监控体系。

- [x] **P3-1 精确缓存（`app/cache/exact_cache.py`）**
  - [x] 对规范化请求（Model + Messages + 参数）做 SHA-256 Hash 存入 Redis
  - [x] 严格界定可缓存条件（`temperature == 0` 或显式开启缓存，跳过含随机性/Tool Call 请求）
  - [x] 支持缓存命中后的非流式直返与**模拟 SSE 流式回放**
- [x] **P3-2 语义缓存（`app/cache/semantic_cache.py`）**
  - [x] 接入轻量 Embedding（支持本地轻量模型或 Mock/API Embedding）+ 向量相似度检索（余弦相似度 + 可配置阈值如 `0.92`）
  - [x] 通过单轮准入、租户和系统提示隔离保护语义缓存
  - [x] 流式透传时边转发边聚合完整文本，流正常结束后异步回写缓存
- [x] **P3-3 智能路由（`app/routing/router.py`）**
  - [x] **分级降本路由**：基于 Prompt 长度、代码/推理特征规则或轻量分类器打分，将简单请求路由至低成本小模型，复杂推理路由至强模型
  - [x] **动态负载均衡**：实现 Least-Inflight（最小在途请求数）与基于实时 TTFT 的 **EWMA（指数加权移动平均）** 动态选路，联动 Phase 2 熔断器剔除不健康节点
- [x] **P3-4 可观测性三支柱（`app/observability/` + `docker-compose.yml`）**
  - [x] 结构化 JSON 日志（自动附带 `trace_id`、provider、model、ttft_ms、tokens、cache_hit）
  - [x] 暴露 Prometheus `/metrics`：QPS Counter、TTFT/TPOT Histogram（合理分桶算 P50/P95/P99）、在途连接 Gauge、熔断状态、缓存命中率、Token 消耗与估算节省费用
  - [x] 在 `docker-compose.yml` 中编排 Prometheus + Grafana 并提供开箱即用 Dashboard 配置

**Phase 3 验收结果。** 实际启动 Docker Redis、Prometheus 和 Grafana。Prometheus 网关目标为 UP，预配置的 10 个 Grafana 面板共 14 条查询均返回实时数据。详见 [Phase 3 实施计划](phase3-plan.md)。

---

## Phase 4：高并发压测、性能调优与工程化交付（Week 4）

**目标**：拿到真实可复现的压测与调优对比数据，完成一键容器化交付与简历亮点沉淀。

- [x] **P4-1 自动化压测套件（`scripts/loadtest.py` / `k6`）**
  - [x] 场景 A：短文本高 QPS 吞吐压测（打向 Mock Upstream）
  - [x] 场景 B：500~1000+ 并发长流式 SSE 连接压测（观测 P99 网关附加延迟、RSS 内存与协程数）
  - [x] 场景 C：慢消费者混合流量压测（验证背压不 OOM）
- [x] **P4-2 性能剖析与量化调优**
  - [x] 使用 `cProfile` 与 `tracemalloc` 定位热点和内存分配
  - [x] 测量转发 SSE 帧二次 JSON 解码的开销，并记录前后对比
  - [x] 产出至少 2~3 组**优化前 vs 优化后**对比数据（如连接池参数、序列化优化、Worker 数配置）
- [x] **P4-3 容器化与文档交付**
  - [x] 编写生产级 `Dockerfile` 与全栈 `docker-compose.yml`（Gateway + Mock + Redis + Prometheus + Grafana）
  - [x] 绘制最终架构图、把压测对比数据与面试核心亮点整理进 `README.md`

**Phase 4 验收里程碑**：新环境一条 `docker compose up` 全链路拉起，拥有完整的压测报告与可演示的监控看板。

第四阶段已完成四场景对比、真机剖析与 Docker Compose 全栈验证。Python 3.11 和 3.13 各通过 100 项测试。见[压测报告](benchmark-report.md)。
