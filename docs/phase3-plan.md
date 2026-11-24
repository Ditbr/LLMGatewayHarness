# Phase 3 详细工程计划表：多级缓存、智能路由与可观测性体系

> **阶段起点**：基于已收官交付的 Phase 1 + Phase 2 基线（提交 `6696afd`，Python 3.11 / 3.13 下含真实 Redis 共 69 项测试全绿）。异步代理底座、双协议流式状态机、Redis Lua 双维限流、三态熔断器与首包前切备均已稳定冻结。
>
> **阶段目标**：补齐 AI Gateway 区别于传统 Nginx/Envoy 的核心业务价值——**Exact + Semantic 两级降本缓存（含流式回放）**、**复杂度分级 + EWMA/Least-Inflight 动态智能路由**、以及**结构化 JSON 日志 + Prometheus/Grafana 可观测性三支柱**，同时严格保持既有 69 项测试 100% 兼容。

---

## 任务总览

| 编号 | 任务名称 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- |
| **P3-1** | 依赖、配置扩展与精确缓存（Exact Cache + SSE 回放） | `pyproject.toml`、`requirements.txt`、`app/config.py`、`.env.example`、`app/cache/models.py`、`app/cache/exact_cache.py` | `[x]` |
| **P3-2** | 语义缓存（离线安全 Embedding + 向量检索 + 多轮防污染 + 流式聚合回写） | `app/cache/embeddings.py`、`app/cache/semantic_cache.py`、`app/cache/manager.py` | `[x]` |
| **P3-3** | 智能路由（复杂度分级降本 + Least-Inflight / EWMA 动态选路） | `app/routing/classifier.py`、`app/routing/router.py`、`app/providers/registry.py` | `[x]` |
| **P3-4** | 可观测性三支柱（JSON 访问日志 + Prometheus `/metrics` + Grafana 看板） | `app/observability/logging.py`、`app/observability/metrics.py`、`app/main.py`、`docker-compose.yml`、`deploy/prometheus/`、`deploy/grafana/` | `[x]` |
| **P3-5** | 缓存、路由与观测自动化测试套件 + 双端交付 | `tests/test_cache.py`、`tests/test_routing.py`、`tests/test_observability.py`、`docs/project-plan.md`、`docs/phase3-plan.md`、`docs/development-log.md` | `[x]` |

---

本地验收已通过。Python 3.11 和 3.13 在真实 Redis 下均通过 86 项测试。Docker 启动 Redis、Prometheus 和 Grafana；Prometheus 目标为 UP，Grafana 自动加载 10 个面板，面板的 14 条查询均返回实时数据。缓存采用租户隔离，语义缓存额外限制系统提示与生成参数；发生切备时，备选上游的响应不写入原路由的缓存键。

## 请求全链路编排顺序（Phase 3 目标态）

```text
Inbound POST /v1/chat/completions
   │
   ├─ 0. TraceIdMiddleware (contextvars) & 计时起点 start_time
   ├─ 1. GatewayResilience.reserve()（RPM 防刷 + TPM 预扣）
   │
   ├─ 2. SmartRouter.classify_and_plan(request, breaker_states)：
   │      ├─ 若 model 为逻辑别名 ("auto" / "router:auto")：按复杂度打分选小模型(simple)或大模型(complex)
   │      ├─ 若 model 为显式模型名（如 gpt-4o-mini / claude-*）：保留原模型，不破坏已有行为
   │      └─ 结合熔断状态 + Least-Inflight + EWMA TTFT 输出有序 RouteTarget 候选链
   │
   ├─ 3. CacheManager.lookup(request, routed_model)（仅在可缓存条件满足时触发）：
   │      ├─ 触发边界：temperature == 0 或显式请求头 X-Cache-Control: force（且无 X-Cache-Control: bypass）
   │      ├─ L1 Exact Cache（SHA-256 规范化 Hash -> Redis/Memory，Fail-Open）
   │      ├─ L2 Semantic Cache（仅限单轮问答，按 system_hash + model 分区做余弦相似度检索）
   │      └─ 命中（HIT-EXACT / HIT-SEMANTIC）：
   │           ├─ 非流式：直返缓存响应 + 响应头 X-Cache / X-Route-Tier / X-Routed-Model
   │           ├─ 流式：SSE 回放器分块输出标准 OpenAI chunks + 可选 usage + [DONE]
   │           └─ 结算：TPM actual_tokens = 0（全额退还预扣），累加缓存命中与节省成本指标
   │
   ├─ 4. Cache MISS -> 上游执行（复用 Phase 1 & Phase 2 call_upstream + ProxyStreamResponse）：
   │      ├─ 进入时 router.on_start(target)（in_flight += 1，更新 Gauge）
   │      ├─ 流式请求：边透传边聚合完整文本（仅收到完整 [DONE] 且无流内错误时异步回写缓存）
   │      ├─ 非流式请求：拿到有效响应后回写缓存
   │      └─ 退出时 router.on_end(target, ttft, success)（in_flight -= 1，更新 EWMA）
   │
   └─ 5. Observability 收尾：
          ├─ 上报 Prometheus Counter / Gauge / Histogram（TTFT, TPOT, QPS, Tokens, Cost, CB State）
          └─ 输出单行结构化 JSON 访问日志（含 trace_id、cache_status、route_tier、ttft_ms 等）
```

> **兼容性关键决策**：OpenAI 默认采样温度非确定性（`temperature=None`），且 Phase 1 / Phase 2 的回归测试会重复发送相同 Prompt 来验证限流、熔断和切备。因此默认**仅当 `temperature == 0` 或客户端显式携带 `X-Cache-Control: force` 时启用缓存读写**；携带 `X-Cache-Control: bypass` 时强制跳过缓存。这样既符合大模型工程语义，又确保原有 69 项测试零回归。

---

## 逐项详细设计与验收标准

### P3-1：依赖、配置扩展与精确缓存（Exact Cache）

1. **新增依赖与配置**：
   - 在 [pyproject.toml](file:///Users/xub233/LLMharness/pyproject.toml) 与 [requirements.txt](file:///Users/xub233/LLMharness/requirements.txt) 中增加 `prometheus-client>=0.20.0`（纯 Python 轻量包，3.11/3.13 零编译依赖）。
   - 在 [config.py](file:///Users/xub233/LLMharness/app/config.py) 与 [.env.example](file:///Users/xub233/LLMharness/.env.example) 新增 Phase 3 配置项：
     - 缓存：`cache_enabled: bool = True`、`cache_backend: Literal["redis", "memory"] = "redis"`、`exact_cache_ttl_seconds: int = 300`、`exact_cache_max_entries: int = 1000`、`semantic_cache_enabled: bool = True`、`semantic_cache_threshold: float = 0.90`、`semantic_cache_ttl_seconds: int = 300`、`semantic_cache_max_entries: int = 500`、`cache_replay_chunk_size: int = 12`。
     - 智能路由：`router_small_model: str = "gpt-4o-mini"`、`router_large_model: str = "claude-sonnet-4-6"`、`router_complex_char_threshold: int = 300`、`router_ewma_alpha: float = 0.3`、`router_inflight_weight: float = 0.2`。
     - 观测：`metrics_enabled: bool = True`、`log_json_enabled: bool = True`。
2. **缓存数据模型与流式回放器（`app/cache/models.py`）**：
   - 定义 `CachedCompletion(content, model, finish_reason, prompt_tokens, completion_tokens, created_at)`。
   - 实现 `replay_cached_sse(cached, include_usage, chunk_size)`：把缓存文本按固定字符块切片，依次输出标准的 OpenAI SSE 帧（首帧 `role: "assistant"` → 文本增量帧 → `finish_reason: "stop"` 帧 → 若 `include_usage` 输出 `choices: []` 的 `usage` 帧 → `data: [DONE]\n\n`），与真实上游格式 100% 一致。
3. **精确缓存（`app/cache/exact_cache.py`）**：
   - 规范化 Key 生成：对 `(routed_model, messages, temperature, top_p, max_tokens, stop)` 使用 `orjson.dumps(..., option=orjson.OPT_SORT_KEYS)` 后取 SHA-256，拼接命名空间 `llmharness:cache:exact:v1:{hash}`。
   - 提供 `MemoryExactCache`（有界 `OrderedDict` LRU + TTL，防内存泄漏）与 `RedisExactCache`（`GET` / `SETEX` + 复用 Phase 2 风格 Fail-Open 降级）。
   - **缓存雪崩防护**：写入 TTL 附加 ±10% 随机抖动（Jitter），避免批量缓存同时过期引发回源尖刺。

---

### P3-2：语义缓存（Semantic Cache + 离线安全 Embedding + 防多轮污染）

1. **可插拔 Embedding 抽象（`app/cache/embeddings.py`）**：
   - 定义 `EmbeddingProvider` 协议：`async def embed(self, text: str) -> list[float]`。
   - **内置零下载本地编码器（`HashingNGramEmbedder`）**：基于中英文字符 n-gram（2-gram / 3-gram）+ 词特征哈希投影到固定维度（如 256 维）并做 L2 归一化，通过 `asyncio.to_thread` 执行，毫秒级耗时、零外网下载依赖，离线测试稳定捕获语义近似问法（如 `"什么是 ASGI"` vs `"请问什么是 ASGI？"`）。
   - **可扩展外部编码器（`OpenAIEmbeddingProvider`）**：通过网关已有单例 `httpx.AsyncClient` 调用 `/v1/embeddings`（生产环境可一行配置切换为真实 Embedding 模型）。
2. **防多轮上下文污染与作用域隔离（`app/cache/semantic_cache.py`）**：
   - **严格单轮准入**：仅当 `messages` 不包含 `assistant` / `tool` 轮次且只有 1 条 `user` 消息时才允许查/写语义缓存，彻底避免多轮对话中“它是什么”这类指代语句错命中其他上下文。
   - **作用域分区**：按租户、路由模型、系统提示、生成参数和编码器划分独立检索分区，防止不同 System Prompt 或不同模型之间交叉串台。
   - **向量检索与存储**：使用标准 `redis:7-alpine` 兼容的 Hash/JSON 存储（不强制依赖专用 Redis Stack 镜像）与本地内存有界 LRU 向量表（支持 Fail-Open），查询时过滤过期项并计算余弦相似度，命中最高分且 `score >= semantic_cache_threshold` 才返回 `HIT-SEMANTIC`。
3. **统一缓存门面与流式安全回写（`app/cache/manager.py`）**：
   - `CacheManager` 串联 `ExactCache → SemanticCache`，返回 `CacheLookupResult(status, entry, similarity)`。
   - **流式回写安全边界**：流式请求 MISS 后边转发边收集 `delta.content`；**只有当流正常收到 `[DONE]` 且无中途错误/断连时**才回写缓存，防止把残缺半截回答写进缓存污染后续用户！

---

### P3-3：智能路由（分级降本 + Least-Inflight / EWMA 动态选路）

1. **复杂度分级分类器（`app/routing/classifier.py`）**：
   - 抽象 `ComplexityClassifier` 协议，实现轻量确定性 `HeuristicClassifier`（微秒级无阻塞）：
     - 综合特征打分：总字符数/估算 Token 数、是否包含代码块（`` ``` ``）、栈追踪或推理关键词（如 `架构`、`证明`、`优化`、`algorithm`、`refactor`、`step by step`）、多轮对话轮数。
     - 输出 `RouteDecision(tier="simple" | "complex", score: float, reason: str)`。
   - 当请求 `model` 为 `"auto"` 或 `"router:auto"` 时自动映射到 `router_small_model`（`simple`）或 `router_large_model`（`complex`）；并在响应头附加 `X-Route-Tier` 与 `X-Routed-Model`。
2. **动态健康度与延迟选路（`app/routing/router.py` & [registry.py](file:///Users/xub233/LLMharness/app/providers/registry.py)）**：
   - `SmartRouter` 维护每个候选 `RouteTarget`（或 Provider）的实时运行态：
     - `in_flight: int`（在途请求数）；
     - `ewma_ttft: float | None`（指数加权移动平均 TTFT：`ewma = alpha * ttft + (1 - alpha) * ewma`）。
   - 选路排序策略：
     1. 联动 Phase 2 的 `CircuitBreaker`：处于 `OPEN`（冷却未满）的候选排到末尾或剔除；
     2. 对于同一等级的多个健康候选（支持在配置中为同一模型/等级绑定多个上游 Endpoint 或主备池），按综合负载得分 `score = effective_ttft * (1 + inflight_weight * in_flight)` 升序排列（无 TTFT 历史样本时按 `in_flight` 优先均衡分流）；
     3. 输出有序 `list[RouteTarget]` 无缝交给现有 `call_upstream()` 执行重试与首包前 Fallback。

---

### P3-4：可观测性三支柱（结构化日志 + Prometheus + Grafana）

1. **结构化 JSON 访问日志（`app/observability/logging.py`）**：
   - 请求完成（正常、缓存命中、限流、故障或断连）时统一输出单行 JSON 日志，包含字段：
     `timestamp`、`level`、`trace_id`、`tenant_hash`、`requested_model`、`routed_model`、`route_tier`、`provider`、`stream`、`status_code`、`cache_status`、`ttft_ms`、`tpot_ms`、`total_ms`、`prompt_tokens`、`completion_tokens`、`error_type`。
2. **Prometheus 指标体系与 `/metrics` 端点（`app/observability/metrics.py` & [main.py](file:///Users/xub233/LLMharness/app/main.py)）**：
   - 使用独立 `CollectorRegistry`（避免多测试进程重复注册冲突），在 `GET /metrics` 暴露标准 Prometheus 文本格式：
     - `llm_gateway_requests_total`（Counter：`provider`, `model`, `status`, `cache_status`, `route_tier`）
     - `llm_gateway_in_flight_requests`（Gauge：`provider`, `model`）
     - `llm_gateway_ttft_seconds`（Histogram，分桶 `[0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0]`，标签 `provider`, `model`）
     - `llm_gateway_tpot_seconds`（Histogram，分桶 `[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]`，标签 `provider`, `model`）
     - `llm_gateway_request_duration_seconds`（Histogram：`provider`, `model`, `stream`）
     - `llm_gateway_cache_events_total`（Counter：`layer`, `result`）
     - `llm_gateway_tokens_total`（Counter：`provider`, `model`, `type` = `prompt`/`completion`/`saved`）
     - `llm_gateway_estimated_cost_usd_total`（Counter：`provider`, `model`, `kind` = `spent`/`saved`）
     - `llm_gateway_circuit_breaker_state`（Gauge：`provider`，`0=closed, 1=half_open, 2=open`）
   - 流式 TPOT 使用输出块时钟估算。在至少发送两个文本块时，计算 `(last_output_time - first_output_time) / (output_chunks - 1)`。
3. **Prometheus + Grafana 一键编排**：
   - 新增 `deploy/prometheus/prometheus.yml`（抓取网关 `/metrics`，支持宿主机 `host.docker.internal:8000` 与容器网络）。
   - 新增 `deploy/grafana/provisioning/datasources/prometheus.yml`、`deploy/grafana/provisioning/dashboards/` 及开箱即用看板 JSON（面板包含：QPS & 错误率、TTFT/TPOT P50/P95/P99、缓存命中率、模型分级路由占比、各 Provider 熔断状态、Token 消耗与估算节省费用）。
   - 在 [docker-compose.yml](file:///Users/xub233/LLMharness/docker-compose.yml) 中加入 `prometheus` 与 `grafana` 服务并通过 `docker compose config` 校验。

---

### P3-5：测试矩阵与验收里程碑

新增三个聚焦测试模块，全面覆盖单元与真实回环端到端场景：

| 测试文件 | 测试场景 | 核心验收断言 |
| :--- | :--- | :--- |
| **`tests/test_cache.py`** | Exact Cache 命中/跳过/TTL/流式回放 | `temperature=0` 二次请求命中返回 `X-Cache: HIT-EXACT` 且上游调用数不增；流式命中正确输出完整 SSE 与 `[DONE]`；`temperature=0.7` 或 `X-Cache-Control: bypass` 绕过缓存；命中缓存后 TPM 预扣全额退还 |
| **`tests/test_cache.py`** | Semantic Cache 相似度命中、多轮防污染、残缺流不回写、Redis Fail-Open | 语义相近单轮问答返回 `X-Cache: HIT-SEMANTIC`；无关问法 MISS；多轮对话绕过语义缓存；不同 System Prompt 隔离；流式中途断连/超时**不写入**缓存；Redis 不可达时自动降级内存缓存 |
| **`tests/test_routing.py`** | 分级降本路由与动态负载选路 | `model="auto"` 简单问候走 `router_small_model`（`X-Route-Tier: simple`），长文本/代码推理走 `router_large_model`（`X-Route-Tier: complex`）；显式模型名保持原路由；相同等级多候选下，高 TTFT 或高 `in_flight` 节点自动让位于更快/更空闲节点，且跳过 `OPEN` 熔断节点 |
| **`tests/test_observability.py`** | `/metrics` 指标与结构化 JSON 日志 | `/metrics` 返回 HTTP 200 与有效 Prometheus 文本，请求后准确累加 QPS、TTFT/TPOT Histogram、缓存命中、节省 Token 与熔断状态 Gauge；捕获日志验证合法 JSON 格式且携带完整 `trace_id`、`cache_status`、`route_tier` |

**Phase 3 完成标志**：
1. 原有 Phase 1 + Phase 2 全部 69 项测试 + Phase 3 新增测试在 Python 3.11 与 Python 3.13（含真实 Docker Redis）100% 通过。
2. `docker compose config` 校验通过，本地拉起 Redis + Prometheus + Grafana 后，Grafana 面板可实时展示网关指标。
3. 更新 [project-plan.md](file:///Users/xub233/LLMharness/docs/project-plan.md)、本计划表与 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)，提交并同步推送至 GitHub 与 Gitee。

实现提交 `fb4087c` 已同步至 GitHub 与 Gitee，两端的 `main` 已用 `git ls-remote` 核对。
