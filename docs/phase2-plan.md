# Phase 2 详细工程计划表：分布式双维限流、三态熔断与首包前故障转移

> **阶段起点**：基于已验收交付的 Phase 1 基线（提交 `c27649c`，Python 3.11 / 3.13 下 36 项测试全绿）。`AbstractProvider.open_stream()` 已在发送 HTTP 响应头前完成状态码与首帧校验，并产出 `StreamStats(ttft_seconds, usage)`；`ProxyStreamResponse` 已精确追踪 `headers_sent` 与全程 `http.disconnect`。
>
> **阶段目标**：在不破坏现有流式背压与断连语义的前提下，落地生产级高可用三件套——**RPM/TPM 原子限流（含预扣校准与 Fail-Open）**、**手写滑动窗口三态熔断器**、**Full Jitter 退避重试与跨 Provider 首包前 Fallback**。

---

## 任务总览

| 编号 | 任务名称 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- |
| **P2-1** | 依赖、配置扩展与离线安全的 Token 估算器 | `pyproject.toml`、`requirements.txt`、`app/config.py`、`.env.example`、`app/resilience/token_counter.py` | `[x]` |
| **P2-2** | 内存 + Redis Lua 原子 RPM/TPM 双维限流（预扣、校准、Fail-Open） | `app/resilience/rate_limiter.py`、`docker-compose.yml` | `[x]` |
| **P2-3** | 手写滑动时间窗三态熔断器（Closed / Open / Half-Open 并发探针锁） | `app/resilience/circuit_breaker.py` | `[x]` |
| **P2-4** | Full Jitter 退避重试、主备 Fallback 链与网关主流程编排 | `app/resilience/retry.py`、`app/providers/registry.py`、`app/main.py`、`mock_upstream/server.py` | `[x]` |
| **P2-5** | 高并发竞态与故障注入测试套件 + 双端交付 | `tests/test_resilience.py`、`docs/project-plan.md`、`docs/phase2-plan.md`、`docs/development-log.md` | `[x]` |

---

本地验收已通过。在 Docker Redis 7.4.12 下，Python 3.11.18 和 3.13.18 均通过 62 项测试，其中 36 项是第一阶段回归。100 次并发请求中有 30 次带主路由故障条件，客户端收到 100 次 HTTP 200。复现命令参见 [README](../README.md)，详细过程见[开发日志](development-log.md)。

## 请求全链路编排顺序（Phase 2 目标态）

```text
Inbound POST /v1/chat/completions
   │
   ├─ 1. 提取租户标识 (X-API-Key / Bearer Token / anonymous)
   ├─ 2. 异步估算预占额度 reserved_tokens = prompt_tokens + max_tokens_budget (asyncio.to_thread)
   ├─ 3. RateLimiter.acquire(tenant, req=1, tokens=reserved_tokens)
   │      ├─ Redis 正常：执行单次 Lua 脚本原子检查并扣减 RPM 与 TPM
   │      ├─ Redis 异常：触发 Fail-Open 自动切换进程内 MemoryRateLimiter（绝不返回 500）
   │      └─ 超限拒绝：直接返回 HTTP 429 + Retry-After 响应头
   │
   ├─ 4. 解析候选路由链 registry.resolve_chain(model) -> [PrimaryTarget, FallbackTarget, ...]
   │
   ├─ 5. 遍历候选 Target（仅在 headers_sent == False 的首包前阶段执行）：
   │      ├─ 检查该 Provider 的 CircuitBreaker.allow_request()
   │      │    └─ 若处于 OPEN 或 HALF_OPEN 探针已满：跳过当前 Provider，直接尝试下一个 Fallback
   │      ├─ 在当前 Provider 内按 RetryPolicy 执行调用（非流式 chat_completion / 流式 open_stream）：
   │      │    ├─ 成功：选定当前路由，非流式直接记成功，流式等上游正常结束后记成功
   │      │    ├─ 可重试故障（429/5xx/Timeout/NetworkError）：通知 CircuitBreaker.record_failure()，
   │      │    │   按 Full Jitter 退避（受剩余 timeout_total 约束）重试；耗尽后切下一个 Fallback
   │      │    └─ 不可重试客户端错误（400/422）：不计入熔断故障、不重试、不切备，直接返回错误
   │      └─ 客户端主动断连（CancelledError）：不计入熔断故障，立即中止并进入清理结算
   │
   └─ 6. 响应结束 / 中断退出时（AsyncExitStack 统一保障）：
          └─ RateLimiter.reconcile(tenant, reserved_tokens, actual_tokens) 多退少补
```

---

## 逐项详细设计与验收标准

### P2-1：依赖、配置扩展与离线安全的 Token 估算器

1. **新增依赖**（[pyproject.toml](file:///Users/xub233/LLMharness/pyproject.toml) 与 [requirements.txt](file:///Users/xub233/LLMharness/requirements.txt)）：
   - `redis>=5.0.0`（使用 `redis.asyncio` 连接池）
   - `tiktoken>=0.7.0`（本地 BPE 分词估算）
2. **新增配置项**（[config.py](file:///Users/xub233/LLMharness/app/config.py) 与 [.env.example](file:///Users/xub233/LLMharness/.env.example)）：
   - 限流开关与阈值：`rate_limit_enabled: bool = True`、`rate_limit_backend: Literal["redis", "memory"] = "redis"`、`rate_limit_rpm: int = 60`、`rate_limit_tpm: int = 100_000`、`rate_limit_default_max_tokens: int = 512`。
   - 熔断器参数：`cb_window_seconds: float = 30.0`、`cb_min_requests: int = 5`、`cb_failure_rate_threshold: float = 0.5`、`cb_cooldown_seconds: float = 15.0`、`cb_half_open_max_probes: int = 1`。
   - 重试与切备参数：`retry_max_attempts: int = 2`、`retry_base_delay: float = 0.1`、`retry_max_delay: float = 2.0`、`enable_fallback: bool = True`。
3. **离线安全的异步分词器（`app/resilience/token_counter.py`）**：
   - 使用 `await asyncio.to_thread(...)` 执行分词计算，避免大 Prompt 阻塞事件循环。
   - **关键工程细节**：`tiktoken` 首次加载编码表若本机无缓存会尝试联网下载；网关请求只读取已缓存且校验通过的编码表。缓存缺失、读取失败或校验失败时，按 UTF-8 字节估算；预热方法见 README。

---

### P2-2：内存 + Redis Lua 原子 RPM/TPM 双维限流（`app/resilience/rate_limiter.py`）

1. **统一接口抽象**：
   - `acquire(key: str, tokens: int) -> RateLimitDecision`（含 `allowed: bool`、`retry_after: float`、`remaining_rpm: int`、`remaining_tpm: int`）。
   - `reconcile(key: str, reserved_tokens: int, actual_tokens: int) -> None`。
2. **双桶联合原子扣减（核心面试点）**：
   - 同一租户维护两个令牌桶：**RPM 桶**（容量 `rpm`，填充速率 `rpm / 60.0` 个/秒）与 **TPM 桶**（容量 `tpm`，填充速率 `tpm / 60.0` 个/秒）。
   - **禁止部分扣减**：在单次 Lua 脚本（及内存版同一把锁）内同时校验 `rpm_tokens >= 1` 且 `tpm_tokens >= requested_tokens`；若任一维度不足，**两个桶都不扣减**，并取两者还需等待时间的较大值（向上取整，最小 `1` 秒）作为 `Retry-After`。
   - Redis Key 使用 Hash 存储 `{rpm_tokens, tpm_tokens, last_refill}`，每次更新设置合理的 `PEXPIRE` 自动清理冷数据。
   - **单次请求超过桶上限保护**：若单次 `requested_tokens > tpm_capacity`，直接拒绝避免永久死等。
3. **TPM 预扣与事后校准（Pre-deduct & Reconcile）**：
   - 请求前预扣：`reserved = prompt_tokens + (request.max_tokens or settings.rate_limit_default_max_tokens)`。
   - 响应结束后校准 `delta = reserved - actual`：
     - **非流式成功**：`actual = response.usage.total_tokens`（缺失时用本地估算）。
     - **握手失败且全部 Fallback 失败**：未产生上游生成消耗，`actual = 0`，全额退回预扣的 TPM。
     - **流式正常完成**：优先取 `opened.stats.usage.total_tokens`。
     - **流式中途断连 / 流式半途超时**：若尚未收到 `usage` 帧，按 `prompt_tokens + 已转发输出文本估算 token 数` 作为 `actual`，退回未消耗的预占差额。
     - 退还时上限截断至 `tpm_capacity`；若真实消耗超出预扣（`delta < 0`），允许扣减至 `0`（不报错中断已完成响应）。
4. **Fail-Open 降级（Composite / Resilient Limiter）**：
   - 封装 `FailOpenRateLimiter(primary=RedisRateLimiter, fallback=MemoryRateLimiter)`；
   - 当 Redis 连接超时、拒绝连接或抛出 `RedisError` 时，记录告警日志并无缝切到本地内存桶执行限流，Redis 恢复后自动切回，网关本身绝不因 Redis 故障返回 `500`。

---

### P2-3：手写滑动时间窗三态熔断器（`app/resilience/circuit_breaker.py`）

1. **数据结构与无外部依赖实现**：
   - 按 Provider 实例名（如 `openai_compat`、`anthropic`）各自维护独立的 `CircuitBreaker`，时间源统一使用可注入的 `clock: Callable[[], float] = time.monotonic`（方便单测零等待推进时间！）。
   - 采用固定分桶环形数组（如 10 个子桶覆盖 `cb_window_seconds`）统计窗口内的成功数与失败数，空间与时间复杂度均为 `O(1)`。
2. **故障判定边界**：
   - **计入熔断失败**：`UpstreamError` 且状态码为 `429` 或 `>= 500`、`TimeoutError`、`httpx.TimeoutException`、`httpx.RequestError`。
   - **不计入熔断失败**：客户端参数/鉴权错误（`400 / 401 / 403 / 404 / 422`）以及客户端主动断开触发的 `CancelledError`。
3. **三态流转与防并发穿透**：
   - `CLOSED`：窗口总样本数 `>= cb_min_requests` 且 `failure_rate >= cb_failure_rate_threshold` → 切换为 `OPEN`。
   - `OPEN`：冷却期 `cb_cooldown_seconds` 内所有请求直接抛 `CircuitOpenError`；冷却期满后首个请求将其推进至 `HALF_OPEN`。
   - `HALF_OPEN`：严格限制最多 `cb_half_open_max_probes`（默认 `1`）个并发探测请求在途；探测期间其余并发请求立即抛 `CircuitOpenError` 交由 Fallback 处理（防止惊群打垮刚恢复的上游）：
     - 探测成功（非流式拿到合法响应，或流式正常结束）→ 清空旧窗口计数，恢复 `CLOSED`。流式握手成功后继续持有探针，以便识别中途读取故障。
     - 探测失败（包括流式探针中途因上游 `ReadTimeout` 失败）→ 立即重新打开为 `OPEN` 并重置冷却计时。

---

### P2-4：Full Jitter 重试、主备 Fallback 链与主流程集成

1. **重试退避策略（`app/resilience/retry.py`）**：
   - 可重试异常：`UpstreamError(status_code in {429, 500, 502, 503, 504})`、`TimeoutError`、`httpx.TimeoutException`、`httpx.RequestError`。
   - 退避计算（AWS Full Jitter）：
     `delay = random.uniform(0, min(max_delay, base_delay * (2 ** attempt)))`
   - 若上游 `429` 或异常携带合法短 `Retry-After` 且不超过剩余总预算，可作为退避下限参考；任何 sleep 前必须检查请求剩余 `timeout_total`，预算不足立即放弃重试。
2. **跨 Provider 候选路由链（[registry.py](file:///Users/xub233/LLMharness/app/providers/registry.py)）**：
   - 新增 `RouteTarget(provider: AbstractProvider, upstream_model: str)` 与 `resolve_chain(model: str) -> List[RouteTarget]`：
     - 请求 `gpt-*` / `deepseek-*`：主路由 `(openai_compat, request.model)`，启用 Fallback 时备选 `(anthropic, settings.fallback_anthropic_model)`；
     - 请求 `claude-*`：主路由 `(anthropic, request.model)`，启用 Fallback 时备选 `(openai_compat, settings.fallback_openai_model)`。
   - 转发上游时使用 `target.upstream_model`，确保真实跨协议切备时目标 Provider 能识别模型名。
3. **严守流式状态边界（[main.py](file:///Users/xub233/LLMharness/app/main.py)）**：
   - 在 `ProxyStreamResponse._proxy` 中，重试与 Fallback 循环**只包裹 `open_stream(...)`**（此时 `headers_sent == False`，尚未向下游发送任何字节，前一次失败的 `httpx.Response` 已由 `open_stream` 内部自动关闭）。
   - 一旦某个 `RouteTarget` 的 `open_stream` 返回 `OpenedStream`，即锁定该 Provider 开始向客户端发送 `http.response.start` 与 SSE 帧；后续流传输过程中若发生异常，仅输出 SSE 错误帧并更新熔断统计，**绝不重放或切换 Provider**。
   - 在网关 `lifespan` 中通过异步上下文管理 `redis.asyncio.Redis` 客户端连接池的初始化与释放。
4. **增强 Mock 故障隔离（[server.py](file:///Users/xub233/LLMharness/mock_upstream/server.py)）**：
   - 支持协议级故障注入头 `X-Mock-OpenAI-Status` / `X-Mock-Anthropic-Status` 与 `X-Mock-OpenAI-TTFT-Ms` / `X-Mock-Anthropic-TTFT-Ms`（优先级高于通用 `X-Mock-Status`），使单次 E2E 请求可以精准模拟“主渠道 503/超时 → 备渠道 200 正常流式返回”。

---

### P2-5：测试矩阵（`tests/test_resilience.py`）与验收里程碑

新增全面覆盖单元与真实回环集成场景的测试套件：

| 测试编号 | 测试对象 | 核心验证断言 |
| :--- | :--- | :--- |
| **R1** | 内存 & Redis Lua 双维原子限流 | 并发突发请求下放行数严格等于桶容量，无竞态超卖；RPM 够但 TPM 不足时 RPM 不被误扣；超限返回 HTTP `429` 及合法 `Retry-After` |
| **R2** | TPM 预扣与多场景事后校准 | 大 `max_tokens` 预扣后按小真实 `usage` 退还差额；握手失败全额退还；流式中途断连按已输出内容部分结算并退还余量 |
| **R3** | Redis 故障 Fail-Open 降级 | 将 `redis_url` 指向不可达端口或中途模拟 `RedisError`，业务请求不报 500，自动降级至内存限流器 |
| **R4** | 三态熔断器状态机与并发探针 | 注入可控 `clock` 验证 `CLOSED → OPEN → HALF_OPEN → CLOSED/OPEN`；验证 `400` 与客户端断连不触发熔断；验证 `HALF_OPEN` 下并发请求仅放行 1 个探针 |
| **R5** | Full Jitter 重试与不可重试短路 | 偶发单次 503 重试后成功；`400`/`422` 零重试立即返回 |
| **R6** | 跨 Provider 首包前 Fallback（非流式 + 流式） | 注入 `X-Mock-OpenAI-Status: 503` 或主渠道 TTFT 超时，网关自动切至 Anthropic 备渠道并输出完整合规的 OpenAI JSON / SSE 流 |
| **R7** | 流式首包后不重放边界 + 熔断联动 | 主渠道熔断 `OPEN` 后后续请求零等待直走备渠道；流式已发出首帧后发生 `ReadTimeout` 不触发切备重放 |

**Phase 2 完成标志**：
1. 原有 Phase 1 全部 36 项测试 + 新增 Phase 2 测试全部通过（同时覆盖真实 Docker Redis 可用与无 Redis 降级场景）。
2. 更新 [project-plan.md](file:///Users/xub233/LLMharness/docs/project-plan.md)、本计划表与 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)，提交并推送到 GitHub 与 Gitee。

实现提交 `3326734` 已推送至 GitHub 和 Gitee，两个远端的 `main` 均已用 `git ls-remote` 核对。
