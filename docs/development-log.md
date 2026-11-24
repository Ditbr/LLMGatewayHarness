# LLMGatewayHarness 开发日志

本文件按时间顺序记录项目实际做过的工作。接手时先看末条记录了解当前版本、验证结果和待办；查阶段范围可参阅[项目总计划](project-plan.md)和[第一阶段计划](phase1-plan.md)。日期和时间均为北京时间。

## 2026-11-19 至 11-23 · 第一阶段起点

| 日期 | 提交 | 交付 |
| --- | --- | --- |
| 11-19 | `48cb544` | 建立仓库，写入项目路线图与第一周学习手册。 |
| 11-22 | `7e58cf9` | 增加四周开发安排和每周后端知识大纲。 |
| 11-23 | `a9df7ea` | 建立 FastAPI 网关、OpenAI 与 Anthropic 适配器、本地 Mock 和基础测试。客户端已有统一入口 `POST /v1/chat/completions`，模型名决定上游协议。 |

## 2026-11-24 · 第一阶段实现与验收

**目标**是在向客户端发出 HTTP 响应头之前确认上游已经开始返回有效数据，并确保流中途出错、客户端离开或读取变慢时，网关能释放连接或限制预读。以下按实施顺序记录。

### 1. 建立本地基线

核对仓库后，采用实际存在的 `docs/phase1-plan.md` 作为实施依据。在项目根目录创建 `.venv`，从 `requirements.txt` 安装依赖，并从 `.env.example` 初始化本机配置。用本地 Mock 作为两个协议的上游。修改代码前，已有的 2 项适配器测试均通过，分别覆盖 Anthropic 请求转换和停止原因映射。

### 2. 把流式握手移到发送 HTTP 响应头之前

原实现先创建 `StreamingResponse`，再在响应体生成器里连接上游。上游此时返回 429 或 500，客户端可能已收到 HTTP 200。另一个问题出在结束通知：生产者用 `put_nowait` 投递结束标记，队列已满时会丢弃标记，消费者取完最后一帧后还会继续等待。

在适配器基类中增加共享的 `open_stream()`。它发送上游请求、检查状态码，再读取并转换第一个有效 SSE 帧。握手成功后，`OpenedStream` 将首帧、后续帧迭代器、首帧耗时、用量统计和关闭连接的方法一起交给网关。非 200 响应、无效首帧和握手超时都会进入清理路径。原有的 `stream_chat_completion()` 保留并复用此流程。[适配器基类](../app/providers/base.py)

网关由 `ProxyStreamResponse` 监听客户端断连，监听从等待上游首帧持续到最后一次发送。握手成功后先发送已读到的首帧，再通过有界队列转发后续帧。生产者用 `await queue.put(...)` 投递数据和正常结束标记，队列满时暂停预读。超时处理随请求进度而变。[网关实现](../app/main.py)

| 发生时机 | 客户端观察到的结果 |
| --- | --- |
| 握手期间上游返回 429 或 500 | 收到相应的 HTTP 429 或 500，响应体为 JSON。 |
| 等待上游响应头或首个有效帧超过 TTFT 时限 | 收到 HTTP 504。无效上游首帧映射为 502。 |
| 已收到首帧，后续数据停顿超过读取时限 | 保持已经发出的 HTTP 200，通过 SSE 返回 `ReadTimeout` 错误帧并结束。 |
| 整个请求超过总时限 | 总预算从握手开始计算。已开始传输时，通过 SSE 报告超时并关闭上游连接。 |
| 客户端主动关闭 | 取消握手或正在进行的转发，清理生产者任务和上游响应。 |

### 3. 核对两个协议的输出

- **OpenAI 兼容协议。** 解析完整 SSE 事件，包括多行 `data`。首帧前跳过心跳注释，首个数据块按 OpenAI chunk 模型校验。流式请求向上游请求用量统计，客户端显式关闭 `include_usage` 时，网关仍记录用量并过滤独立的用量帧。[OpenAI 适配器](../app/providers/openai_compat.py)
- **Anthropic 协议。** 非流式请求将系统提示从消息列表提取到 `system`。流式输出把 `message_start` 转成助手角色帧，把文本增量转成 `delta.content`，把 `end_turn` 映射为 `stop`。启用用量输出时，在 `[DONE]` 前发送 `choices: []` 的用量帧。[Anthropic 适配器](../app/providers/anthropic.py)

### 4. 给断连和卡顿增加可验证的依据

为 Anthropic Mock 补齐 `X-Mock-Stall-After` 和 `X-Mock-Stall-Seconds`，使两个协议都能在指定位置暂停。新增 `GET /mock/stats`，返回活跃、正常完成、已取消三类流计数。测试在请求前后比较计数，确认关闭连接确实传到了上游。[Mock 服务](../mock_upstream/server.py)

### 5. 执行测试并检查实际 HTTP 行为

从 2 项基线测试起步，首轮实现通过 18 项，再补充首帧异常、队列预读上限、用量统计和分层超时测试。最终运行 `.venv/bin/pytest -v`，**27 项全部通过**。其中 8 项在适配器测试文件中，另 19 项包括 18 项真实回环 TCP 测试和 1 项直接控制消费者的背压测试。[适配器测试](../tests/test_adapters.py) · [流式验收测试](../tests/test_e2e_streaming.py)

| 验证对象 | 操作及结果 |
| --- | --- |
| 双协议正常请求 | 分别请求 OpenAI 和 Claude 模型。非流式校验文本、结束原因与用量；慢速逐帧读取时，两者均能拼回完整文本，并收到用量帧和 `[DONE]`。 |
| 首帧前故障 | 两种协议分别注入 429、500 和 1500 ms 首帧延迟。TTFT 配为 600 ms，实际 HTTP 状态码分别为 429、500、504。 |
| 首帧后卡顿 | 让两个上游在第 2 个文本块处暂停 3 秒。250 ms 的读取时限触发，客户端收到 `ReadTimeout`，活跃流归零，取消计数增加 1。 |
| 主动断连 | 两个协议分别读取两帧后关闭连接，测试在 0.5 秒窗口内观察到活跃流归零、取消计数增加 1。另对 OpenAI 验证了握手期间取消。 |
| 队列背压 | 直接暂停消费者，排除本机 TCP 缓冲的干扰。队列容量为 2 时，首帧之后有 1 帧已交付、2 帧排队、1 帧阻塞在入队操作；恢复消费后，其余帧按顺序交付并正常结束。 |
| 时间预算 | OpenAI 首帧等待 350 ms，超过后续读取时限 250 ms，但在 600 ms 的 TTFT 内成功。另将总时限设为 500 ms，握手先用去约 300 ms，后续传输按剩余预算超时。 |

随后按默认端口分别启动网关（8000）和 Mock（8001）。两边的 `/healthz` 均返回 HTTP 200 和 `X-Trace-Id`。使用 `curl -N` 访问网关，`gpt-4o-mini` 与 `claude-test` 各收到 14 帧，包括用量帧和 `[DONE]`。联调完成后已关闭这两个本地进程。[启动命令与请求示例](../README.md)

环境与代码检查还覆盖了 `pip check`、`compileall` 和 `git diff --check`。一次全库 Ruff 检查报告了类型标注、导入顺序等风格问题；修改中整理了相关导入，未做全库风格清理。

### 6. 提交并核对双端交付

| 时间 | 操作 | 核对结果 |
| --- | --- | --- |
| 13:08 | 在本地 `main` 提交第一阶段代码、测试及计划更新。 | 实现提交为 `ba31cdf`。 |
| 13:54 | 收到推送指示后，勾选 P1-5，提交交付记录，再将 `main` 推送到 GitHub（`origin`）与 Gitee（`gitee`）。 | 交付提交为 `187ff22`。用 `git ls-remote` 分别核对，两端 `refs/heads/main` 都指向该提交。此前已有的本地 README 编辑保留在工作区。 |

## 2026-11-24 · 建立持续开发日志

按要求回查提交历史、阶段计划、实现和测试，将第一阶段过程补录到本文件。在仓库根目录写入[后续任务记录约定](../AGENTS.md)，供新会话接手时读取。建档时重新运行 `.venv/bin/pytest -q --disable-warnings`，结果为 **27 passed in 10.15s**；再次核对两个远端，`main` 均指向 `187ff22`。

**交接状态。** 第一阶段已交付。项目总计划中的下一项是 Phase 2 的 RPM/TPM 限流，本次工作止于建档。

### 后续如何追加

下一次工作从文件末尾新起一个同级日期标题。可复制下列结构，按实际执行顺序填写。一次任务跨多天时，保留上次停下的位置，并在恢复当天续写。

```markdown
## YYYY-MM-DD · 阶段与任务名称

**目标与起点。** 记录需求、任务编号、起始状态和相关文件。

1. 按时间顺序记录实际执行的步骤、关键命令、涉及的文件和选择该方案的原因。
2. 如遇失败，写明如何复现、观察到什么、如何定位和修复，以及复测结果。

**验证。** 写明执行的命令、环境和实际结果；尚未验证的部分注明原因。
**交付与交接。** 写明已知的提交、分支、推送或部署结果，以及剩余工作和接续位置。
```

## 2026-11-24 · 第一阶段代码审查修复

按[修复清单](phase1-fix.md)复核 F1-1 至 F1-5。开始时双端 `main` 均为 `187ff22`，工作区已有 README 导航变更和修复清单。

1. 将 OpenAI 兼容适配器的下游用量帧改为显式启用。参数化覆盖默认和显式关闭两种情况，验证两类适配器仍记录用量，OpenAI 请求仍向上游启用用量统计。
2. 补齐非流式响应验证。OpenAI 复用现有响应模型，Anthropic 在转换前校验消息、内容块和用量。将非法 JSON、数组顶层和缺字段等上游响应归为带 Provider 名的 `UpstreamError(502)`。
3. 将流式响应的标志移到 `http.response.start` 发送完成后。测试暂停 HTTP 200 响应头发送，使总时限在这个位置到期，断言客户端先收到 HTTP 504 响应头，再收到 JSON 响应体，同时确认上游响应已关闭。
4. 在 `pyproject.toml` 中将最低版本设为 Python 3.11，覆盖当前超时处理所用的异常语义。暂存 README 导航、修复清单、实现和测试。

**验证。** Python 3.13.18 上运行 `.venv/bin/pytest -v`，36 项通过。用 `uv run --no-project --python 3.11 --with-requirements requirements.txt python -m pytest -q` 在独立的 Python 3.11.18 环境中复测，36 项通过。提交前通过 `git diff --cached --check`。

**交付与交接。** 修复提交为 `39f9c6e`。分别执行 `git push origin main` 和 `git push gitee main`，用 `git ls-remote` 验证两端指向该提交。勾选 F1-5 并将验收结果纳入阶段计划。下一项仍是 Phase 2 的 RPM/TPM 限流。


## 2026-11-24 · 编写第二阶段详细工程计划

**目标与起点。** 基于第一阶段修复交付后的基线（`c27649c`，双端已同步，36 项测试通过），制定 Phase 2（分布式限流、三态熔断、退避重试与首包前 Fallback）的可执行详细工程计划。

1. 先核对本日志最近交接记录、[第一阶段修复清单](phase1-fix.md)、[网关主入口](../app/main.py)、[路由注册表](../app/providers/registry.py) 与 [配置模块](../app/config.py)，确认 `open_stream()` 首帧握手、`StreamStats` 用量采集和 `headers_sent` 精确追踪已全部就绪。
2. 编写 [Phase 2 详细工程计划表](phase2-plan.md)（拆解为 `P2-1` 至 `P2-5`），明确全链路编排顺序与关键工程边界：
   - `tiktoken` 通过 `asyncio.to_thread` 异步执行并提供无网离线回退估算；
   - Redis Lua 单脚本同时校验并原子扣减 RPM 与 TPM（任一不足均不误扣），通过 `AsyncExitStack` 在非流式结束、握手全败、流式正常结束、流式中途断连四条路径统一做 TPM 差额校准，并封装 `FailOpenRateLimiter` 保障 Redis 故障时自动降级到内存桶；
   - 手写基于单调时钟与环形时间分桶的 `CLOSED / OPEN / HALF_OPEN` 熔断器，排除客户端 4xx 与主动断连，限制 `HALF_OPEN` 并发探针防穿透；
   - 扩展 `ProviderRegistry.resolve_chain()` 支持跨协议主备模型映射，重试与 Fallback 严格限制在 `headers_sent == False` 的首包前阶段，并为 Mock 上游规划协议级独立故障注入头（`X-Mock-OpenAI-Status` / `X-Mock-Anthropic-Status`）。
3. 在 [README](../README.md) 文档导航中补充 Phase 2 计划表入口。

**验证。** 本次仅新增和更新规划文档，未改动业务代码；工作区当前包含 `docs/phase2-plan.md`、`README.md` 与本日志更新，待提交。
**交付与交接。** 规划文档已就绪，尚未提交或推送。下一步可按 [phase2-plan.md](phase2-plan.md) 从 `P2-1`（依赖与离线安全 Token 估算器）和 `P2-2`（内存 + Redis Lua 双维限流）开始编码实现。

## 2026-11-24 · 第二阶段实现与验收

**目标与起点。** 从双端已同步的 `c27649c` 开始，按 [Phase 2 详细计划](phase2-plan.md) 实现 RPM/TPM 限流、三态熔断和首帧前重试与切备。

1. 增加 Redis、tiktoken 依赖和默认配置。提示词分词移到 `asyncio.to_thread`；网关仅使用已缓存且哈希匹配的 `cl100k_base` 编码表，离线时按 UTF-8 字节估算。默认限额从每租户 60 RPM 和 100,000 TPM 开始，API Key 和 Bearer 共用租户口径。
2. 实现内存和 Redis 双桶。Redis 使用单次 Lua 脚本和服务端时钟原子校验并扣减两个额度，桶耗尽返回 HTTP 429 和整数 `Retry-After`。结束时以实际用量修正 TPM，所有握手均失败时退回预扣额度，流中途断开且缺用量帧时按已转发文本的 UTF-8 字节估算。Redis 故障时降级到单进程内存桶。恢复后新请求使用 Redis，已接纳请求仍在原后端结算。
3. 用 10 个固定时间分桶和单调时钟维护每个 Provider 的熔断状态。限制半开探针数量，旧状态的在途结果用代次隔离。流式探针在首帧握手后继续持有到流结束，所以半途中读超时可重新打开熔断器。客户端离开会释放探针。
4. 按剩余总时限执行 Full Jitter 重试，解析上游 `Retry-After` 并跳过超预算等待。备选路由替换为目标协议配置的模型名。前置重试仅包裹 `open_stream()`，流内错误走 SSE 错误帧并计入熔断。Mock 增加两套独立状态码与首帧延迟故障头。
5. 首次新增用例运行发现断连断言低估了中文标点的字节数。修正测试，先核对实际输出再按其 UTF-8 长度验证结算。最低依赖复测发现 `redis-py 5.0.0` 没有 `aclose()`，网关生命周期改用新旧客户端共有的异步上下文管理接口。

**验证。** 用 Docker `redis:7-alpine` 在动态回环端口运行 Redis 7.4.12。Python 3.13.18 运行 `TEST_REDIS_URL=redis://<回环地址>/0 .venv/bin/pytest -v`，62 项通过。Python 3.11.18 用 `uv run --no-project --python 3.11 --with-requirements requirements.txt --with 'redis==5.0.0' --with 'tiktoken==0.7.0' python -m pytest -q` 带相同 Redis 地址复测，62 项通过。另外未设置 Redis 测试地址时，Phase 2 套件有 24 项通过、2 项真实 Redis 专项按条件跳过。Docker Compose 配置、依赖检查、Ruff 基础错误检查和 Git 空白检查均通过。

**量化结果。** 两个独立 Redis 连接并发发起 50 次扣减，TPM 先耗尽时放行 3 次且保留剩余 RPM；另一路 RPM 先耗尽时放行 5 次。24 个并发半开请求只有 1 个获得探针。网关并发发送 100 次请求，其中 30 次携带主路由 503 故障注入头，全部返回 HTTP 200。测试还覆盖不可达 Redis、主备双向切换、首帧后读超时和断连结算。

**交付与交接。** 提交 `3326734` 包含第二阶段实现、测试和使用说明。用 `git push origin main` 与 `git push gitee main` 推送，并用 `git ls-remote` 核对两端指向该提交。已停止临时测试容器。勾选 P2-5 后提交交付记录，后续从项目总计划的 Phase 3 开始。


## 2026-11-24 · 第二阶段代码审查

**目标与起点。** 从已交付的 `a634270`（双端 `main` 已同步）出发，按 [Phase 2 详细计划](phase2-plan.md) 对限流、熔断、重试切备实现与测试进行全面 Code Review。

1. 逐文件审阅 `app/resilience/`（`token_counter.py`、`rate_limiter.py`、`circuit_breaker.py`、`retry.py`、`gateway.py`）、`app/main.py`、`app/config.py`、`app/providers/registry.py`、`app/providers/base.py`、`app/providers/openai_compat.py`、`app/providers/anthropic.py` 及 `tests/test_resilience.py`。
2. 识别出 4 项可改进问题（按优先级）：
   - **P1（流式总超时未记入熔断失败）**：`app/main.py` 中 `ProxyStreamResponse._proxy` 在首帧已发送后触发 `timeout_total` 时，`TimeoutError` 绕过 `_bounded_sse_stream` 的 `on_error`，`stream_error` 保持 `None`，`finally` 误调 `breaker.release(permit)` 而未调 `breaker.record_failure(permit)`（半开探针也无法重开熔断器）。
   - **P2（Redis 挂起时缺少降级冷却窗口）**：`FailOpenRateLimiter.acquire` 在 Redis 丢包挂起时每次请求都会先等 `redis_timeout`（250 ms）再切内存桶，高并发下会放大全站延迟并堆积超时连接。
   - **P2（超桶容量单请求返回误导性 `429 Retry-After: 1`）**：单次预扣 `tokens > tpm_capacity` 永远无法通过，却返回 `Retry-After: 1` 诱导客户端死循环重试。
   - **P3（防御性与热点细节）**：`Reservation.observe_frame` 建议用 `event.get("choices") or []` 防显式 `null`；`CircuitBreaker.release` 建议加 `self._probes > 0` 防下溢；`tracked_send` 逐帧二次 `orjson.loads` 可作为 Phase 4 性能剖析优化点。

**验证。** 在本机 `.venv`（Python 3.13.18，未设置 `TEST_REDIS_URL`）运行 `.venv/bin/pytest -v`，结果为 **60 passed, 2 skipped in 17.96s**（2 项真实 Redis 专项按条件跳过）。本次审查未修改业务代码。
**交付与交接。** 已将审查结论追加至本日志（尚未提交或推送）。下一步可先编写 `docs/phase2-fix.md` 修复 P1/P2 问题，或直接进入 Phase 3（多级缓存、智能路由与可观测性）。


## 2026-11-24 · 输出第二阶段修复清单

**目标与起点。** 将上一轮第二阶段代码审查结论沉淀为可执行修复文档，便于逐项实施与验收。

1. 新建 [Phase 2 修复清单](phase2-fix.md)（`F2-1` 至 `F2-5`），细化每项问题的精确位置、根因、修改方案与新增测试用例设计（覆盖流式 `timeout_total` 熔断计数、`FailOpenRateLimiter` 冷却窗口、超 TPM 桶容量请求错误语义、以及 `observe_frame` / `CircuitBreaker.release` 防御性检查）。
2. 在 [README](../README.md) 文档导航中补充 `docs/phase2-fix.md` 入口。

**验证。** 仅新增与更新文档，未改动业务代码。
**交付与交接。** 文档已写入本地工作区，尚未提交或推送。下一步按 [phase2-fix.md](phase2-fix.md) 逐项修复 `F2-1 ~ F2-5`。

## 2026-11-24 · 第二阶段代码审查修复

**目标与起点。** 基于 `a634270` 按 [Phase 2 修复清单](phase2-fix.md) 实施。两端的起始 `main` 一致，工作区已有审查记录、修复清单和 README 导航链接。

1. 将流式总时限抛出的异常纳入当前 Provider 的熔断统计，优先保留已捕获的上游读取错误。通过真实 HTTP 验证，关闭态和半开态下总时限到期均发送 `TimeoutError` SSE 错误帧，熔断转为 OPEN，备用上游未接到请求。
2. 为 Redis 故障降级加入可配置冷却窗口，默认 5 秒。冷却期间直接使用内存桶，到期只允许一个在途探针。探针失败则重新冷却，成功才恢复；旧请求返回不会提前改变故障状态。测试使用注入时钟，分别验证冷却期、探针失败续期、探针在途和恢复后的访问次数。
3. 在预扣前检查单请求 TPM 容量。超容量返回 HTTP 400 且没有 `Retry-After`；测试覆盖流式与非流式，确认桶未被创建，上游未收到请求。普通瞬时限流仍返回 429 和等待时间。
4. 用量估算将 `choices: null` 视为空列表。半开探针改用按许可身份管理的集合，重复释放也不会腾出其他请求占用的名额。将 SSE 二次 JSON 解码的开销测量加入 Phase 4 压测计划。

**验证。** 用临时 Docker Redis 7.4.12，设置 `TEST_REDIS_URL` 后在 Python 3.13.18 和 3.11.18 上分别运行全量测试，均为 **69 passed**，包含 62 项既有测试与 7 项新增回归测试。Python 3.11 同时使用依赖下限 Redis 客户端 5.0.0 和 tiktoken 0.7.0。Ruff 基础检查、`pip check` 与 `git diff --check` 均通过。

**交付与交接。** 修复提交 `1a75ac1` 已推送至 GitHub 和 Gitee，使用 `git ls-remote` 核实两端指向该提交。临时 Redis 容器已停止，F2-1 至 F2-5 已全部勾选。下一项为 Phase 3。


## 2026-11-24 · 整体进展复核（Phase 1 & Phase 2 收官验收）

**目标与起点。** 基于双端已同步的 `6696afd`，复核 [Phase 2 修复清单](phase2-fix.md)（`F2-1` 至 `F2-5`）的落地质量及全项目当前进度。

1. 核对提交 `1a75ac1` 对 `app/main.py`、`app/resilience/rate_limiter.py`、`app/resilience/circuit_breaker.py`、`app/resilience/gateway.py`、`app/config.py` 及 `tests/test_resilience.py` 的改动，确认所有 4 项审查问题均已高质量关闭，未发现新的逻辑缺陷或竞态问题：
   - `F2-1`：流式总超时已回填 `stream_error` 并正确触发熔断（已覆盖关闭态与半开态回归测试）；
   - `F2-2`：`FailOpenRateLimiter` 引入冷却窗口、单探针并发锁与故障代次（`_outage`）隔离，兼顾防惊群与防旧请求误续期；
   - `F2-3`：单请求超 TPM 桶容量在扣减前直接返回 HTTP 400（无 `Retry-After`、不创建桶、不访上游）；
   - `F2-4`：`CircuitPermit` 采用对象身份集合（`eq=False`）防重复释放串槽，`observe_frame` 兼容 `"choices": null`。
2. 核对 [项目总计划](project-plan.md)，确认 Phase 1 与 Phase 2 全部子项均已勾选交付，Phase 4 压测项已补充 `observe_frame` 二次解码开销测量。

**验证。** 在本机 `.venv`（Python 3.13.18，未设置 `TEST_REDIS_URL`）运行 `.venv/bin/pytest -v`，结果为 **67 passed, 2 skipped in 19.90s**；结合上一条交接记录中带 Docker Redis 的 Python 3.11/3.13 **69/69** 全通结果，Phase 1 + Phase 2 达到可稳定冻结交付状态。
**交付与交接。** 本次仅复核并追加开发日志（未改动业务代码，日志更新尚未提交）。项目整体已完成 2/4 阶段，下一项为编写并推进 **Phase 3（精确/语义缓存、智能路由与 Prometheus/Grafana 可观测性）** 详细计划。


## 2026-11-24 · 编写第三阶段详细工程计划

**目标与起点。** 基于 Phase 1 & Phase 2 冻结基线（`6696afd`，双端同步），编写 [Phase 3 详细工程计划表](phase3-plan.md)，覆盖多级缓存、智能路由与可观测性三支柱。

1. 新建 [docs/phase3-plan.md](phase3-plan.md)（拆解为 `P3-1` 至 `P3-5`），重点明确以下架构与兼容边界：
   - **缓存准入与既有测试兼容**：默认仅对确定性请求（`temperature == 0`）或显式 `X-Cache-Control: force` 启用缓存，并支持 `bypass`；缓存命中后将 TPM 实际消耗记为 `0`（保留 RPM 防刷、退还 TPM 预扣），且流式请求仅在完整收到 `[DONE]` 无错误时回写缓存。
   - **离线安全 Semantic Cache**：抽象 `EmbeddingProvider` 接口，内置零下载的 `HashingNGramEmbedder`（支持离线单测与毫秒级计算），同时预留 `OpenAIEmbeddingProvider`；强制单轮准入并按 `(model, system_hash)` 分区防止多轮上下文污染；兼容标准 `redis:7-alpine` 并支持 Fail-Open。
   - **两级智能路由**：`model="auto"` 触发轻量启发式复杂度分级（`simple` / `complex`），显式模型名保持原语义；动态选路综合熔断状态、Least-Inflight 与 EWMA TTFT 输出有序候选链接入 `call_upstream()`。
   - **可观测性三支柱**：单行结构化 JSON 访问日志、独立 `CollectorRegistry` 的 Prometheus `/metrics`（含 TTFT / TPOT 分桶 Histogram、缓存命中率、Token 与估算节省费用、熔断状态 Gauge），以及 `docker-compose.yml` 编排 Prometheus + 自动配置 Grafana 看板。
2. 在 [README](../README.md) 文档导航中补充 Phase 3 计划表入口。

**验证。** 仅新增与更新规划文档，未修改业务代码。
**交付与交接。** `docs/phase3-plan.md`、`README.md` 与本日志已更新在本地工作区，尚未提交或推送。下一步可按 `P3-1 → P3-5` 启动第三阶段编码实现。

## 2026-11-24 · 第三阶段开工前核对

**目标与起点。** 收到按 `phase3-fix` 继续下一阶段的指示。检查工作区（含未跟踪文件）、本地 Git 历史和两端分支。工作区已有 [第三阶段详细计划](phase3-plan.md)，GitHub 与 Gitee 的 `main` 均为 `6696afd`。检查范围内没有 `phase3-fix` 文件。

**验证。** Python 3.13.18 下用 `.venv/bin/pytest -q` 验证基线，67 项通过，2 项真实 Redis 测试按条件跳过。随后用临时 Docker Redis 设置 `TEST_REDIS_URL` 重跑同一套测试，69 项全部通过。测试结束后已关闭临时容器。

**交付与交接。** 等待确认按现有第三阶段计划实施，或提供独立修复清单。此次工作更新开发日志，代码仍处于第二阶段交付版本。

## 2026-11-24 · 第三阶段实现与验收

**目标与起点。** 用户确认按 [第三阶段计划](phase3-plan.md) 实施。起始提交为 `6696afd`，真实 Redis 下已有 69 项回归通过，工作区已有第三阶段计划和 README 导航。

1. 在网关生命周期内共享 Redis 客户端，接入精确缓存和语义缓存。精确键使用规范化请求的 SHA-256，含租户与路由模型，内存使用有限 LRU，写入 TTL 加抖动。语义检索限单轮文本，分区加入租户、系统提示、路由模型、编码器和采样参数。默认使用离线 n-gram，外部 Embedding 可选，故障时仍可精确缓存或回源。
2. 流式命中按字符分块回放，按请求选项发用量帧，且完整发送 `[DONE]`。RPM 继续计数，命中时 TPM 实际消耗置零。流式回写限制聚合大小，只有正常输出完成才写入，断连、错误与切备响应不会写入原模型键。
3. `auto` / `router:auto` 用提示词特征分级，同级配置候选按在途请求和 EWMA 首帧耗时选路，并读取熔断器的可用状态。显式模型继续使用原候选链。HTTP 返回缓存状态、路由等级及实际目标模型。
4. 接入独立 Prometheus 注册表和 JSON 访问日志，覆盖正常完成、命中、错误及断连。TPOT 按实际发送的文本块间隔估算。费用由 `METRICS_MODEL_PRICES` 提供，未定价模型按零统计费用。编排 Prometheus 与 Grafana，预配置 10 个面板。
5. 首次回归发现流式捕获调用了尚未接入的 `Reservation.observe_event()`，导致启用限流的流式请求中断。将 SSE 解码提取为共享入口，流式捕获解析一次后同时更新观测和 TPM，原有流式行为复测通过。

**验证。** 以 Docker Compose 启动 Redis、Prometheus 和 Grafana。设置 `TEST_REDIS_URL` 后，Python 3.13.18 和 Python 3.11.18 均通过 **86 项**测试，其中 69 项为前两阶段回归，17 项为本阶段新增。Python 3.11 同时使用 Redis 5.0.0、tiktoken 0.7.0 和 prometheus-client 0.20.0。执行 `docker compose config --quiet`、容器内 `promtool check config`、Ruff 基础检查和 `git diff --check`。

**现场联调。** 通过 Uvicorn 启动网关和 Mock，连续发送相同的 `model=auto` 流式请求，确认从 MISS 转为 HIT-EXACT。Prometheus 目标为 UP，QPS 查询获得正值。通过 Grafana 数据源代理执行看板的 14 条 PromQL，全部返回数据，10 个面板已由配置自动加载。确认网关控制台输出可独立解析的 JSON 访问日志。测试使用本地 Mock 和固定示例费率。

**交付与交接。** 用 `git push origin main` 和 `git push gitee main` 交付实现提交 `fb4087c`，通过 `git ls-remote` 核实两端均指向该提交。验收用的 Uvicorn 进程和 Docker Compose 服务已关闭。P3-1 至 P3-5 全部勾选，下一阶段从压测和工程化计划开始。
