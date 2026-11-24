# Phase 3 Code Review 修复清单（Fix Plan）

> 基于提交 `fb4087c` / `cf86053` 的第三阶段代码审查结果整理。按优先级逐项修复并补充回归测试，验证通过后同步推送至 GitHub 与 Gitee，再进入 Phase 4 压测与性能剖析。

---

## 修复项总览

| 编号 | 优先级 | 问题描述 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **F3-1** | **P1** | 流式收尾扣留 `final_message` 等待写缓存，客户端见 `[DONE]` 即断连时会误报 `499` 且取消缓存写入 | `app/main.py`、`tests/test_cache.py`、`tests/test_observability.py` | `[x]` |
| **F3-2** | **P1** | `RedisSemanticCache` 单一全局 ZSET 不清理过期键，且单租户高频写入会驱逐全站其他租户缓存 | `app/cache/semantic_cache.py`、`tests/test_cache.py` | `[x]` |
| **F3-3** | **P2** | `CacheManager._use` 缺少故障代次隔离与可注入时钟，且与限流器共享 Redis 却各自独立承受一次超时惩罚 | `app/resilience/rate_limiter.py`、`app/cache/manager.py`、`app/main.py`、`tests/test_cache.py` | `[x]` |
| **F3-4** | **P2** | 429/400/422 误计入缓存 `bypass`、缓存命中拉低上游 Provider TTFT P50、Grafana Panel 5 零命中空图 | `app/observability/metrics.py`、`app/gateway_flow.py`、`deploy/grafana/dashboards/gateway.json`、`tests/test_observability.py` | `[x]` |
| **F3-5** | **P3** | 分类器把 `system` 消息纳入推理关键词扫描；非流式 E2E 耗时混入 `ewma_ttft`；`in_flight` 防下溢 | `app/routing/classifier.py`、`app/routing/router.py`、`app/gateway_flow.py`、`tests/test_routing.py` | `[x]` |
| **F3-6** | **P3** | 全量复测（含真实 Redis + Python 3.11/3.13 + PromQL 校验）、更新日志并双端推送 | `docs/phase3-fix.md`、`docs/development-log.md`、`README.md` | `[x]` |

---

## 逐项问题分析与修改方案

### F3-1（P1）：修复流式 `[DONE]` 发出后客户端断连误判 `499` 与丢失缓存写入

- **问题位置**：
  - [main.py](file:///Users/xub233/LLMharness/app/main.py#L129-L148)（`TraceIdMiddleware` 的 `completed` 判定）
  - [main.py](file:///Users/xub233/LLMharness/app/main.py#L297-L307) & [main.py](file:///Users/xub233/LLMharness/app/main.py#L396-L400)（`tracked_send` 扣留 `final_message` 等待 `flow.store()`）
- **根因与风险**：
  - 当前 `tracked_send` 在收到 `capture.done`（即 `data: [DONE]\n\n` 已发往客户端）后，扣留了最后的空 `more_body: False` 帧，等待 `await flow.store(...)` 写完 Redis 再发送。
  - 大量合规 SSE 客户端与 SDK 在读到 `data: [DONE]` 后会立刻关闭连接而不等待 TCP FIN：
    1. 此时 `TraceIdMiddleware` 中的 `completed` 仍为 `False`，收到 `http.disconnect` 后会把一笔**完全成功的流式响应误标为 `status_code=499, error_type="ClientDisconnect"`**；
    2. `_cancel_on_disconnect` 会取消外层协程，连带打断正在执行的 `await flow.store(...)`，导致缓存写不进去。
- **修复方案**：
  1. 在 `capture.done` 且 `stream_error is None` 时，将 `await flow.store(...)` 包裹在 `with anyio.CancelScope(shield=True):` 中（内部已有 `move_on_after` 上限保护），确保客户端见 `[DONE]` 关闭连接不会打断缓存回写；
  2. 在 `TraceIdMiddleware` 中（或通过 `observed` 状态标志，例如 `observed.completed = True` 在发送完 `[DONE]` 时置位），只要 `[DONE]` 帧已发出，后续客户端主动关闭连接不再覆写 `status_code=499` / `error_type="ClientDisconnect"`。
- **新增测试**：
  - 模拟流式客户端在读到 `data: [DONE]` 后立即断开连接（同时给 `cache.store` 注入 50ms 延迟），验证：
    1. 缓存依然成功写入，紧接着的下一次请求稳定 `HIT-EXACT`；
    2. 访问日志与 Prometheus 指标记录为 `status_code=200` 且 `error_type is None`（不会误报 `499 ClientDisconnect`）。

---

### F3-2（P1）：重构 `RedisSemanticCache` 为按 `scope` 分区索引并自动清理过期键

- **问题位置**：[semantic_cache.py](file:///Users/xub233/LLMharness/app/cache/semantic_cache.py#L61-L99)
- **根因与风险**：
  1. 当前所有租户、所有模型共享单一全局 ZSET `llmharness:cache:semantic:v1:index`。每次语义查询都执行 `ZREVRANGE index 0 -1` 把全站所有租户的键拉回应用层过滤；
  2. 单个高频租户写入 `max_entries`（默认 500）条查询时，Lua 脚本直接 `DEL` 全局最旧成员，**驱逐全站其他租户的语义缓存**；
  3. 被 `SETEX` TTL 淘汰的过期条目仍残留在 ZSET 中，从未清理，导致 `MGET` 持续查询大量失效死键。
- **修复方案**：
  - 将 ZSET 索引改为**按 `scope` 分区**：`index_key = f"{self.prefix}index:{scope}"`（每个租户 + 模型 + system_hash 独立维护上限 `max_entries`），彻底隔离跨租户驱逐与全量扫描；
  - ZSET 分数存**绝对过期时间戳**（利用 Lua 内 `redis.call('TIME')` 计算 `expires_at = now_ms + ttl * 1000`）：
    - 写入 Lua 脚本先执行 `ZREMRANGEBYSCORE KEYS[1] -inf now_ms` 清理已过期成员，再 `SETEX`、`ZADD`、裁剪超出 `max_entries` 的最旧条目，并为 `KEYS[1]` 刷新 `EXPIRE`（如 `ttl + 60`）避免空索引常驻内存；
    - 读取前（或通过只读清理）仅查询当前 `scope` 分区的有效成员（`ZRANGEBYSCORE index_key now_ms +inf`）。
- **新增测试**：
  - 在 [test_cache.py](file:///Users/xub233/LLMharness/tests/test_cache.py) 的 Redis 语义缓存测试中增加：
    1. 租户 A 写满 `max_entries + 5` 条记录后，租户 B 的语义缓存不被驱逐；
    2. 写入短 TTL（如 1 秒）条目到期后，再次写入/查询时其 ZSET 索引成员已被自动清除，不再堆积死键。

---

### F3-3（P2）：抽取共享 Redis Fail-Open 冷却控制器，消除双倍超时惩罚

- **问题位置**：
  - [rate_limiter.py](file:///Users/xub233/LLMharness/app/resilience/rate_limiter.py#L145-L190)
  - [manager.py](file:///Users/xub233/LLMharness/app/cache/manager.py#L69-L93)
  - [main.py](file:///Users/xub233/LLMharness/app/main.py#L68-L98)
- **根因与风险**：
  - `CacheManager._use()` 缺少 Phase 2 `FailOpenRateLimiter` 已验证过的 `_outage` 故障代次隔离与可注入 `clock`；
  - 更重要的是，限流器和缓存共用同一个 `redis` 连接池，却维护两套独立降级状态——当 Redis 发生网络丢包挂起时，同一笔请求先在限流层吃满 `250ms` 超时，再在缓存层再吃一次 `250ms` 超时（单请求白白增加 `500ms`）。
- **修复方案**：
  - 抽取一个轻量共享组件（如 `app/resilience/redis_guard.py` 中的 `RedisFailOpenGuard`），封装冷却期、单探针并发锁、`_outage` 代次与可注入 `clock`；
  - 在 `lifespan` 中为同一个 Redis 连接创建一个共享 `RedisFailOpenGuard` 实例并同时注入 `FailOpenRateLimiter` 与 `CacheManager`（也支持各自独立实例化供单测使用）。
- **新增测试**：
  - 验证当 Redis 挂起超时导致限流器触发降级后，同一请求进入 `CacheManager.lookup()` 时**零等待直走内存缓存**，不会再次请求故障 Redis；并补充 `CacheManager` 冷却期 + 单探针恢复单测。

---

### F3-4（P2）：修正可观测性指标精度与 Grafana 零命中空图

- **问题位置**：
  - [metrics.py](file:///Users/xub233/LLMharness/app/observability/metrics.py#L27) & `#L132-L148`
  - [gateway_flow.py](file:///Users/xub233/LLMharness/app/gateway_flow.py#L54-L57)
  - [gateway.json](file:///Users/xub233/LLMharness/deploy/grafana/dashboards/gateway.json#L199)
- **根因与修复方案**：
  1. **未到缓存层的拒绝不计入 `cache_events_total`**：
     - 将 `RequestObservation.cache_status` 初始默认值设为 `"NONE"`（仅在真正经过 `CacheManager.lookup` 返回 `"BYPASS"` 时才记录 `cache_events_total{layer="none", result="bypass"}`），避免 `429` 限流、`400` 超预算、`422` 参数校验失败误拉高缓存 bypass 计数。
  2. **分离缓存命中与真实上游 Provider 的 TTFT 分布**：
     - 方案二选一（推荐方案 A）：
       - **方案 A**：在 `llm_gateway_ttft_seconds` 与 `llm_gateway_tpot_seconds` 中仅记录真实上游响应，或将缓存命中的 `provider` 标签区分（例如对缓存命中不写入真实上游的 `provider="openai_compat"` TTFT，改为 `provider="cache"`，同时保留 `routed_model` 以便统计按模型的缓存节省 Token 与费用）。这样 Grafana Panel 3 能真实反映上游 Provider 延迟，同时单独呈现 `cache` 的毫秒级曲线！
  3. **Grafana Panel 5 零命中兜底**：
     - 将 [gateway.json](file:///Users/xub233/LLMharness/deploy/grafana/dashboards/gateway.json#L199) 表达式更新为：
       `(sum(rate(llm_gateway_cache_events_total{result="hit"}[1m])) or vector(0)) / clamp_min(sum(rate(llm_gateway_cache_events_total{layer="exact"}[1m])), 0.001)`
- **新增测试**：
  - 在 [test_observability.py](file:///Users/xub233/LLMharness/tests/test_observability.py) 验证：
    1. 触发 `429` 限流拒绝时，`llm_gateway_cache_events_total` 不递增；
    2. 缓存命中与真实上游请求的 TTFT 指标在 `provider` 维度清晰隔离（不会污染真实上游 Provider 的 TTFT 样本）。

---

### F3-5（P3）：分类器作用域修正与路由状态防御性加固

- **问题位置**：
  - [classifier.py](file:///Users/xub233/LLMharness/app/routing/classifier.py#L35-L51)
  - [router.py](file:///Users/xub233/LLMharness/app/routing/router.py#L51-L58)
  - [gateway_flow.py](file:///Users/xub233/LLMharness/app/gateway_flow.py#L96-L99)
- **根因与修复方案**：
  1. `HeuristicClassifier.classify` 仅对 `message.role == "user"` 的消息扫描推理关键词（长度仍可计入或按 `user` 为主），避免 System Prompt 中包含“架构/优化”导致所有 `auto` 请求都被误打到大模型；
  2. `SmartRouter.on_end` 将 `state.in_flight -= 1` 改为 `state.in_flight = max(0, state.in_flight - 1)`；
  3. `RequestFlow.attempt` 仅用流式 `OpenedStream.stats.ttft_seconds`（或单独记录非流式权重/仅当无流式样本时初始化）更新 `ewma_ttft`，避免长文本非流式完整生成耗时（数秒）与流式首字耗时（百毫秒）混在一起污染路由权重。
- **新增测试**：
  - 在 [test_routing.py](file:///Users/xub233/LLMharness/tests/test_routing.py) 增加单测：System Prompt 含“架构优化”但 User 仅为 `"你好"` 时，`model="auto"` 仍稳定路由至 `simple`（小模型）。

---

### F3-6（P3）：全量验收与双端同步

1. 启动 Docker Compose Redis，设置 `TEST_REDIS_URL`，分别在 Python `3.13` 与 `3.11`（含最低依赖版本）下跑通全量 `pytest -v`。
2. 校验 `docker compose config --quiet`、`promtool check config`、Ruff 与 `git diff --check`。
3. 勾选本文件 `F3-1 ~ F3-6`，将修复与验证结果追加至 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)，提交并双端推送至 GitHub 与 Gitee（用 `git ls-remote` 核对）。

## 本次验收

Python 3.13.18 和 Python 3.11.18 在真实 Docker Redis 7.4.12 下均通过 93 项测试。Promtool 验证 14 条看板表达式，缓存命中率在无数据、零命中及 50% 命中时分别返回 0、0、0.5。

语义 Redis 索引升级到 `v2`，部署后语义缓存随请求重新填充。精确缓存继续读取原命名空间。实现与复测详情见[开发日志](development-log.md)。

实现提交 `4885a60` 已推送至 GitHub 与 Gitee，两个远端的 `main` 均已用 `git ls-remote` 核对。
