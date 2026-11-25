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


## 2026-11-24 · 第三阶段代码审查

**目标与起点。** 从已双端交付的 `cf86053`（实现提交 `fb4087c`）出发，按 [Phase 3 详细计划](phase3-plan.md) 逐文件审阅缓存、路由、可观测性实现、Grafana/Prometheus 编排与新增测试。

1. 审阅 `app/cache/`（`models.py`、`embeddings.py`、`exact_cache.py`、`semantic_cache.py`、`manager.py`）、`app/routing/`（`classifier.py`、`router.py`）、`app/observability/`（`logging.py`、`metrics.py`）、`app/gateway_flow.py`、`app/main.py`、`app/config.py`、`docker-compose.yml`、`deploy/` 及 `tests/test_cache.py`、`tests/test_routing.py`、`tests/test_observability.py`。
2. 识别出 5 项值得改进的问题（按优先级）：
   - **P1（流式收尾延迟 `final_message` 导致 `[DONE]` 后断连误判为 499 且丢缓存写入）**：`app/main.py` 中 `tracked_send` 扣留最后一条 `more_body: False` 消息直到 `await flow.store(...)` 完成；若客户端在收到 `data: [DONE]\n\n` 后立刻关闭连接，`TraceIdMiddleware` 因 `completed == False` 会把已成功的流误标为 `499 ClientDisconnect`，且 `_cancel_on_disconnect` 会取消正在进行的缓存写入。
   - **P1（`RedisSemanticCache` 全局共享索引不清理过期键且存在跨租户驱逐）**：`app/cache/semantic_cache.py` 使用单一全局 ZSET `llmharness:cache:semantic:v1:index`，过期条目的 ZSET 成员不会自动清理，每次查询都 `ZREVRANGE 0 -1` 拉全量跨租户键，且单个高频租户写满 `max_entries` 会驱逐其他所有租户的语义缓存。
   - **P2（`CacheManager._use` 缺少故障代次隔离且与限流器各自独立触发 Redis 超时）**：并发失败会重复推后 `_degraded_until`，且缺少可注入时钟；另外与 `FailOpenRateLimiter` 共享同一 Redis 却各自独立等待 250 ms 超时。
   - **P2（可观测性与指标语义细节）**：未到达缓存层即失败的请求（如 429/400/422）会误计入 `cache_events_total{layer="none", result="bypass"}`；缓存命中仍以真实上游 `provider` 标签写入 `ttft_seconds`，高命中率时会把上游 Provider TTFT P50 失真拉低至毫秒级；Grafana 看板 Panel 5（Cache hit rate）在零命中阶段缺少 `or vector(0)` 易显示无数据。
   - **P3（分级分类器与 EWMA 细节）**：`HeuristicClassifier` 把 `system` 消息也纳入推理关键词扫描（含“架构/优化”的系统提示会把所有 `auto` 请求打到大模型）；`RequestFlow.attempt` 对非流式请求把整段 E2E 耗时喂入 `ewma_ttft`；`SmartRouter.on_end` 建议对 `in_flight` 做 `max(0, ...)` 防下溢。

**验证。** 本机 `.venv`（Python 3.13.18，未设置 `TEST_REDIS_URL`）运行 `.venv/bin/pytest -v`，结果为 **83 passed, 3 skipped in 24.95s**（3 项真实 Redis 专项按条件跳过；结合上一交接记录，带 Docker Redis 在 3.11 / 3.13 上均为 86/86 通过）。本次审查未修改业务代码。
**交付与交接。** 已将审查结论追加至本日志（尚未提交或推送）。下一步可先整理 `docs/phase3-fix.md` 修复 P1/P2 问题，或直接编写 Phase 4（压测、性能剖析与容器化交付）详细计划。


## 2026-11-24 · 输出第三阶段修复清单

**目标与起点。** 将第三阶段代码审查识别的 5 项问题整理为可执行修复计划，便于逐项落地与验收。

1. 新建 [Phase 3 修复清单](phase3-fix.md)（`F3-1` 至 `F3-6`），细化每项问题的精确位置、根因分析、修复方案与新增回归测试设计（覆盖 `[DONE]` 后断连防误报 499 与丢缓存、`RedisSemanticCache` 按 `scope` 分区与过期键清理、共享 `RedisFailOpenGuard`、监控指标精度与 Grafana Panel 5 兜底、以及分类器 `system` 消息隔离与 EWMA 细节）。
2. 在 [README](../README.md) 文档导航中补充 `docs/phase3-fix.md` 入口。

**验证。** 仅新增与更新文档，未改动业务代码。
**交付与交接。** 文档已写入本地工作区，尚未提交或推送。下一步按 [phase3-fix.md](phase3-fix.md) 逐项修复 `F3-1 ~ F3-6`。

## 2026-11-24 · 第三阶段代码审查修复

**目标与起点。** 基于双端已同步的 `cf86053`，按 [Phase 3 修复清单](phase3-fix.md) 实施。开工时工作区已有修复清单、README 导航及审查记录。

1. 将成功发送的 `[DONE]` 作为流的完成边界，并记录正常熔断探针结果。缓存写入在有时间上限的屏蔽范围内执行。发送终止帧前登记进行中的写入，同键请求可以短暂等待；发送失败或退出时释放等待者。用真实 HTTP 客户端收到 `[DONE]` 后立即关连接，并给写入注入 50 ms 延迟，验证访问日志及指标为 200、下一请求仍命中缓存。
2. 将 Redis 语义索引升级为按作用域分区的 `v2` 命名空间。Lua 使用 Redis 服务端时钟清除过期成员，裁剪当前分区并设置索引过期时间。真实 Redis 测试验证一个分区写超容量不影响其他分区，并验证 1 秒 TTL 条目过期后在下次查询时从索引清除。旧语义条目随原 TTL 到期，新索引从空状态重建。
3. 复用 Phase 2 降级算法，提取 `RedisFailOpenGuard`，由网关向同一 Redis 池上的限流器和缓存注入同一个实例。测试模拟限流 Redis 超时，确认后续缓存读写直接走内存；注入时钟验证恢复阶段只放行一个探针，旧请求失败不会使已恢复的 Redis 再次进入冷却。
4. 将未触及缓存的请求标记为 `NONE`。缓存命中使用独立的 `provider="cache"` 指标标签。Grafana 命中率在无样本或仅有未命中样本时渲染为零。Promtool 检查全部 14 条表达式，并执行零流量、零命中和 50% 命中三组查询断言。
5. 分类器只统计用户消息，路由 EWMA 只采样流式首帧耗时，路由在途计数减至零为止。真实请求验证含大量推理关键词的系统提示仍将普通问候路由至小模型，并验证非流式调用不会写入首帧 EWMA。

**验证。** 临时容器使用 `redis:7-alpine`，设置 `TEST_REDIS_URL` 后在 Python 3.13.18 和 3.11.18 上运行全量测试，均为 **93 passed**，包含此前 86 项与 7 项新增回归测试。Python 3.11 同时使用 Redis 客户端 5.0.0、tiktoken 0.7.0 与 prometheus-client 0.20.0。Docker Compose 配置、Prometheus 配置、Ruff 基础检查与 Git 空白检查均通过。

**交付与交接。** 修复提交 `4885a60` 已推送至 GitHub 和 Gitee，通过 `git ls-remote` 核对两端 `main`。临时 Redis 容器已停止。F3-1 至 F3-6 已全部勾选，后续从 Phase 4 开始。


## 2026-11-24 · 全项目综合复核（Phase 1 ~ Phase 3 收官验收）

**目标与起点。** 基于双端已同步的 `44f03f8`（Phase 3 修复提交 `4885a60`），对第三阶段全部修复项（`F3-1` 至 `F3-6`）及整个项目（Phase 1 ~ Phase 3）的架构健康度、测试覆盖与 Phase 4 就绪度进行综合 Review。

1. 逐文件核验 `4885a60` 改动：`app/resilience/redis_guard.py`、`app/cache/semantic_cache.py`、`app/cache/manager.py`、`app/main.py`、`app/gateway_flow.py`、`app/observability/metrics.py`、`app/routing/classifier.py`、`app/routing/router.py` 及 `deploy/grafana/dashboards/gateway.json`，确认全部 5 项审查问题均高质量关闭且未引入新竞态：
   - `F3-1`：`[DONE]` 作为流完成边界，屏蔽取消执行缓存回写并用 `pending_write` 协调紧邻同键读取，消除误报 `499` 与丢缓存问题；
   - `F3-2`：`RedisSemanticCache` 升级为 `v2` 按 `{scope}` 分区（兼容 Redis Cluster Hash Slot），Lua 使用服务端时钟清理过期成员并独立裁剪分区；
   - `F3-3`：抽取共享 `RedisFailOpenGuard`，限流与缓存共用同一故障冷却与单探针状态，消除双倍超时惩罚；
   - `F3-4`：未达缓存层的拒绝统一标为 `NONE`，缓存命中独立使用 `provider="cache"` 标签，Grafana Panel 5 零命中返回 `0`；
   - `F3-5`：分类器仅扫描 `user` 消息，路由 `ewma_ttft` 仅采样流式首帧，在途计数做非负保护。
2. 核对项目整体规模与进度：核心代码与测试共约 5,065 行，[项目总计划](project-plan.md) 中 Phase 1 ~ Phase 3 全部勾选交付，仅剩 Phase 4（压测套件、性能剖析调优、容器化全栈交付与简历/架构文档整理）。

**验证。** 在本机 `.venv`（Python 3.13.18，未设置 `TEST_REDIS_URL`）运行 `.venv/bin/pytest -v`，结果为 **89 passed, 4 skipped in 27.07s**（4 项真实 Redis 专项按条件跳过；结合上一交接记录，带 Docker Redis 在 Python 3.11 / 3.13 均为 **93/93** 全通）。本次复核未修改业务代码。
**交付与交接。** 已将综合复核记录追加至本日志（尚未提交或推送）。项目已具备完整功能闭环，下一步建议编写 **Phase 4 详细工程计划（`docs/phase4-plan.md`）**，聚焦压测基线、火焰图/内存调优对比数据与全栈 Docker 交付。


## 2026-11-24 · 编写第四阶段详细工程计划

**目标与起点。** 基于 Phase 1 ~ Phase 3 冻结基线（`44f03f8`，93 项测试全通，双端已同步），起草 [Phase 4 详细工程计划表](phase4-plan.md)，完成项目最后一公里的压测、性能剖析调优与全栈容器化交付规划。

1. 新建 [docs/phase4-plan.md](phase4-plan.md)（拆解为 `P4-1` 至 `P4-4`）：
   - `P4-1`：设计零外部二进制依赖的异步压测套件 `scripts/loadtest.py`，覆盖短文本高 QPS（含直连对照测网关 Overhead）、高并发长流式 SSE、慢消费者背压与缓存+故障注入混合 4 大场景，采集分位延迟（TTFT/TPOT/E2E P50/P95/P99）、RSS 内存与 `/mock/stats` 防泄漏断言；
   - `P4-2`：规划基线采集、`cProfile`/`tracemalloc` 热点剖析及 3 项可量化调优（重点消除热路径 SSE 二次 JSON 解码、`httpx.Limits` + 多 Worker `uvloop` 调优、不可缓存流分片即时释放），并约定全部数据经同环境实跑后沉淀至 `docs/benchmark-report.md`；
   - `P4-3`：规划非 root 瘦身 `Dockerfile` 与 5 服务全栈 `docker-compose.yml`（`redis` + `mock-upstream` + `gateway` + `prometheus` + `grafana`）及容器端到端冒烟验证；
   - `P4-4`：规划 `README.md` 架构图、压测对比摘要、全量双版本复测与双端收官交付。
2. 在 [README](../README.md) 文档导航中补充 Phase 4 计划表入口。

**验证。** 仅新增与更新规划文档，未改动业务代码。
**交付与交接。** `docs/phase4-plan.md`、`README.md` 与本日志已更新在本地工作区，尚未提交或推送。下一步按 [phase4-plan.md](phase4-plan.md) 从 `P4-1` 开始执行压测套件编写与基线采集。

## 2026-11-24 · 第四阶段压测、优化及容器化

**目标与起点。** 按 [Phase 4 计划](phase4-plan.md) 执行。起始提交为 `44f03f8`，工作区已有阶段计划和文档导航。

1. 新建 `scripts/loadtest.py`，支持四种负载、种子、并发、请求数或持续时间、直连对照、分位统计、进程树 RSS/FD 采样与 JSON/Markdown 报告。Mock 新增长度和块数控制，默认行为不变。从起始提交导出独立网关源码，使用与优化版相同的 Mock、客户端和 Redis 镜像；用 Redis DB 分离各组缓存状态。
2. 先跑短请求的 50/100/200 并发、长流的 300/500 并发、慢消费者和缓存加故障注入基线，再用相同参数跑优化版。在单/双 Worker 对照中，分别使用 HTTPX 连接池 500/100 和每 Worker 360/180。用 `cProfile` 与 `tracemalloc` 分开采样。首次提取 profile 时，`pstats.Stats` 拒绝 `Path` 对象；改传字符串后，用已经落盘的 profile 提取结果。
3. 让两种适配器与缓存回放携带已解析的 SSE 元数据，保留普通字节帧处理。减少统计路径重复 UTF-8 计数，并在缓存不再可写时清空已收集文本。固定高频负载的二次解析从 7,560 次降到 0，缓存限额实验保留的分片从 32 降到 0。真实慢消费的 RSS 峰值从 198.48 MiB 升到 221.77 MiB；双 Worker 在 500 并发流中的吞吐低于单 Worker。记录完整对比和限制。[压测报告](benchmark-report.md)
4. 构建 Python 3.12-slim 多阶段镜像，网关与 Mock 共用 UID 10001 的运行镜像，通过各自端口执行健康检查。Compose 启动 Redis、Mock、网关、Prometheus 和 Grafana。网关入口为每次容器启动设置独立的 Prometheus 多进程目录，聚合请求与直方图，通过状态变化更新熔断 Gauge。
5. 用独立 Compose 项目和回环端口执行真实 HTTP 冒烟。两种协议均返回完整 SSE，精确及语义命中、自动分级和故障切备均通过。双 Worker 共用 8 RPM，12 个同租户请求中 8 个通过、4 个返回 429。两个 Worker 都写入指标文件，首次抓取合计 20 次请求，32 条测试访问日志均可分别解析为 JSON。Prometheus 目标为 UP，Grafana 的 10 个面板共 14 条查询返回数据，Mock 活跃流回到 0。

**验证。** `TEST_REDIS_URL` 指向真实 Docker Redis 7.4.12，Python 3.13.18 和 3.11.18 均为 **100 passed**。Python 3.11 使用 Redis 5.0.0、tiktoken 0.7.0、prometheus-client 0.20.0。新增 7 项压测脚本及 SSE 优化回归。Compose 配置、容器内 Prometheus 配置、Ruff 基础检查、依赖与 Git 空白检查均通过。

**交付与交接。** 提交 `b2f95b0` 包含实现、真实压测报告、Docker 编排和回归测试。分别推送至 GitHub 与 Gitee，远端 `main` 核对一致。验收 Compose 服务和压测 Redis 已停止。P4-1 至 P4-4 均已完成。


## 2026-11-24 · 第四阶段代码审查

**目标与起点。** 基于双端已同步的 `bc9249b`（实现提交 `b2f95b0`），对 Phase 4（压测套件、SSE 优化、多进程指标、Docker 全栈编排与压测报告）进行全面 Code Review。

1. 逐文件审阅 `Dockerfile`、`.dockerignore`、`docker-compose.yml`、`scripts/docker-entrypoint.sh`、`scripts/loadtest.py`、`scripts/profile_gateway.py`、`app/schemas/sse.py`、`app/gateway_flow.py`、`app/observability/metrics.py`、`app/resilience/circuit_breaker.py`、`docs/benchmark-report.md`、`README.md` 及新增测试 `tests/test_loadtest_smoke.py`、`tests/test_stream_optimization.py`。
2. 确认实现质量扎实：多阶段非 root 镜像、Prometheus 多进程 `livesum`/`livemax` + `tmpfs`、压测脚本零外置二进制依赖、以及压测报告对收益与退化（如慢消费者 RSS 上升和双 Worker 500 并发长流表现）的客观如实记录均达到高水准。
3. 识别出 3 项可进一步打磨的点（均非阻塞性 Bug，按优先级）：
   - **P2（慢消费者 RSS 上升 +23 MiB 的根因与可解优化）**：`StreamFrame(bytes)` 在有界队列中同时保留了原始 `wire` 字节与完整解析后的 `event: dict`（含整份重复的 32 KiB 文本），导致慢消费者积压场景单帧内存翻倍；若在不可缓存流或帧结构中仅传递轻量元数据（`content_bytes`、`has_content`、`finish_reason`、`model`）而不长期持有完整大 `dict`，可同时实现 0 次二次解码与零额外队列内存占用。
   - **P2（Docker 入口匹配脆弱 & Compose `RATE_LIMIT_RPM` 覆盖 `.env`）**：`scripts/docker-entrypoint.sh` 仅精确匹配 `$1=uvicorn && $2=app.main:app`，若以 `python -m uvicorn` 或前置参数方式启动会静默漏设 `PROMETHEUS_MULTIPROC_DIR`；`docker-compose.yml` 的 `environment.RATE_LIMIT_RPM: "${RATE_LIMIT_RPM:-60}"` 优先级高于 `env_file: .env`，会导致用户写在 `.env` 里的 `RATE_LIMIT_RPM` 被默认 `60` 静默覆盖。
   - **P3（门面文档收尾 & 压测样本时长建议）**：`README.md` 的目录树仍保留 Week 2/3 占位注释且缺少 `app/gateway_flow.py`、`app/schemas/sse.py`、`deploy/`，文档导航未列出 `docs/benchmark-report.md` 和 `docs/development-log.md`；场景 A/50 仅跑 600 请求（耗时 1~2 秒），本机调度抖动较大，后续复测建议拉长至 `--duration 10` 取多轮中位数。

**验证。** 在本机 `.venv`（Python 3.13.18，未设置 `TEST_REDIS_URL`）运行 `.venv/bin/pytest -v`，结果为 **96 passed, 4 skipped in 28.44s**（4 项真实 Redis 专项按条件跳过；结合上一交接记录，带 Docker Redis 在 Python 3.11 / 3.13 均为 **100/100** 通过）。本次审查未修改业务代码。
**交付与交接。** 已将审查结论追加至本日志（尚未提交或推送）。项目四大阶段已全部落地，若需进一步抛光可按上述 3 点做一轮轻量 `phase4-fix`，否则可直接进入简历与面试准备阶段。

## 2026-11-24 · 第四阶段后的补强评估

**目标与起点。** 在 `bc9249b` 的代码和现有 Phase 4 审查基础上，评估项目作为上线服务和演示项目的后续补强方向。

1. 核对请求入口、租户键与部署配置。对外接入的优先事项为验证凭据、以认证后的租户 ID 绑定配额和缓存，以及让 Mock 故障注入仅在演示环境启用。
2. 对照压测报告，确认慢读 RSS、A/50 波动和 B/500 双 Worker 尾延迟是已有基线可跟踪的指标。建议对不可缓存流精简队列元数据，并用多轮长时间跑分复测。
3. 核对 Git 跟踪文件和依赖声明，补强方向包括 PR 自动回归、真实 Redis 与 Compose 冒烟、依赖锁定。核对现有语义缓存、请求 Schema 与上游适配边界，建议补误命中样本集和真实上游契约测试。

**验证与交接。** 本次为静态评估，未运行新的测试，未修改业务代码。保留此前阶段审查记录。


## 2026-11-25 · 输出第四阶段修复与工程补强清单

**目标与起点。** 将第四阶段审查发现的 3 项抛光点与面向生产/面试的高 ROI 工程补强项整理为可执行修复清单。

1. 新建 [Phase 4 修复与工程补强清单](phase4-fix.md)，包含 5 项主线修复（`F4-1` 至 `F4-5`）与 3 项可选进阶加分项（`OPT-1` 至 `OPT-3`）：
   - `F4-1`：用 `slots` 轻量 `FrameMeta` 替换 `StreamFrame` 长期持有的完整 `event: dict`，消除慢消费者队列 32 KiB 文本双份驻留并重跑场景 C 闭环验证；
   - `F4-2`：加固 `scripts/docker-entrypoint.sh` 对 `app.main:app` 的匹配，并移除 `docker-compose.yml` 中覆盖 `.env` 的 `RATE_LIMIT_RPM` 默认值；
   - `F4-3`：补齐网关安全两条底线——请求体大小上限（`413`）与可选白名单 API Key 鉴权（`401`）；
   - `F4-4`：新增带 `redis:7-alpine` 的 GitHub Actions CI 工作流（`.github/workflows/ci.yml`）；
   - `F4-5`：收尾 `README.md` 目录树、导航与压测摘要，完成双版本全量回归与双端同步。
2. 在 [README](../README.md) 文档导航中补充 `docs/phase4-fix.md` 入口。

**验证。** 仅新增与更新文档，未改动业务代码。
**交付与交接。** 文档已写入本地工作区，尚未提交或推送。下一步按 [phase4-fix.md](phase4-fix.md) 逐项实施 `F4-1 ~ F4-5`。

## 2026-11-25 · 第四阶段修复与工程补强

**目标与起点。** 从 `bc9249b` 按 [Phase 4 修复清单](phase4-fix.md) 实施 F4-1 至 F4-5，开工时工作区已有审查记录、修复清单和 README 导航。

1. 将 SSE 帧持有的完整事件改为 `slots` 元数据。供应器直接记录文本字节数等统计字段；不可缓存、超预算及缓存回放的帧丢弃额外文本副本。普通字节帧继续走兼容路径。回归测试让正常流式和回放在任何重复解码时失败，并覆盖 UTF-8 大帧预算。
2. 保持相同 Mock、Redis、请求数、并发度和种子配对复测。首次宽范围复跑在 B/300 出现 7 个客户端 ConnectError，活跃流最终为零，负载工具按成功率下限中止。随后对本清单指定的 C 和高频 SSE 用新进程、同一预热顺序配对复测，两组均成功。慢读 RSS 峰值由 189.547 降至 172.125 MiB，高频 SSE 仍为零二次解码。该轮高频 QPS 为 465.980 → 454.024，E2E P99 为 137.161 → 138.564 ms。保留完整数据与复现步骤。[压测报告](benchmark-report.md)
3. 容器入口按独立参数匹配 `app.main:app` 并保留显式指标目录。移除 Compose 对 RPM 的重复设置。实测 `uvicorn --workers 2 app.main:app` 和 `python -m uvicorn --workers 2 app.main:app` 均初始化两个 Worker 的指标文件；容器读取临时 `.env` 中自定义的 RPM 17。
4. 加入纯 ASGI 入站保护，默认限制 2 MiB，校验声明长度和实际分块总长度，命中限额错误前不进入上游流程。可选 API Key 白名单支持两类鉴权头，租户键使用同一凭据解析规则。真实 TCP 用例覆盖只发送超限长度头、分块临界值、超限以及授权和拒绝路径。
5. 增加 GitHub Actions 双版本作业和 Redis 服务，明确配置 Ruff 默认规则以对齐本地与 CI，避免全仓风格重写。用 actionlint 校验工作流，整理 README 目录、配置说明和复测摘要。

**验证。** `TEST_REDIS_URL` 指向临时 Docker Redis 7.4.12，Python 3.13.18 和 Python 3.11.18 各通过 **110 项**，零跳过。Python 3.11 使用 redis 5.0.0、tiktoken 0.7.0 与 prometheus-client 0.20.0。Ruff、actionlint、Compose 配置、依赖和 Git 空白检查均通过。

**交付与交接。** 提交 `05d44b6` 已推送 Gitee。GitHub HTTPS 推送明确拒绝创建 `.github/workflows/ci.yml`，原因是当前凭据缺少 `workflow` scope；使用经官方主机公钥校验的 SSH 连接复试，现有密钥未获授权。临时 Redis、容器探针和配置验证项目均已停止。F4-1 至 F4-4 已勾选，F4-5 的双端交付待 GitHub 授权。

## 2026-11-25 · 恢复双端同步

**目标与起点。** GitHub 的 `main` 核对为 `bc9249b`，Gitee 的 `main` 与本地均为 `4741a83`。两个待同步提交沿 GitHub 分支快进。

1. HTTPS 凭据缺少创建工作流所需的授权，现有 SSH 密钥也无法访问。下载校验了官方 GitHub CLI，在临时配置目录启动设备授权，请仓库账号批准工作流写入权限。保留了仓库远端设置和系统 Git 凭据配置。

**交付与交接。** 当前等待 GitHub 设备授权。授权后，推送本地 `main`，重新核对双端分支，再查看工作流执行结果并关闭 F4-5。

## 2026-11-25 · Fix 4 双端交付完成

**目标与起点。** 用户批准 GitHub CLI 设备授权。确认仓库账号 `Ditbr` 的授权包含 `workflow` scope。

1. 使用临时 Git 凭据助手快进推送 GitHub 的 `main`。用 `git ls-remote` 分别验证 GitHub 和 Gitee 均指向 `4741a83`。本次推送沿用原远端地址和提交历史，系统 Git 凭据配置保留。
2. 等待 GitHub Actions 完成，并核对作业日志。Python 3.11、3.13 各通过 110 项测试，Ruff 和 Compose 校验均通过。运行器提示 `checkout@v4` 与 `setup-python@v5` 声明的 Node.js 20 已弃用，本次使用 Node.js 24 完成执行。[托管验证记录](https://github.com/Ditbr/LLMGatewayHarness/actions/runs/45522638303)

**交付与交接。** 勾选 F4-5，将确认记录提交并同步到两个远端。
