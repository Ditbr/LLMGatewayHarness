# Phase 1 详细工程计划表：异步代理底座与多协议流式透传

> **阶段目标**：把当前骨架升级为经得起高并发与边界故障考验的异步流式代理底座，所有核心行为（双协议转换、首包前错误边界、分层超时、断连即时止损、有界队列背压）全部通过自动化测试验收，为 Phase 2 的限流/熔断/Fallback 留出干净的扩展边界。

---

## 任务总览

| 编号 | 任务名称 | 涉及文件 | 预计耗时 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **P1-1** | 本地虚拟环境搭建与基础单测验证 | `.venv`、`.env`、`tests/test_adapters.py` | 15 分钟 | `[x]` |
| **P1-2** | 重构流式“首包前握手”与错误边界 | `app/providers/base.py`、`openai_compat.py`、`anthropic.py`、`app/main.py` | 1.5 小时 | `[x]` |
| **P1-3** | 增强 Mock Upstream（补齐 Anthropic 卡死注入 + 活跃流统计接口） | `mock_upstream/server.py` | 30 分钟 | `[x]` |
| **P1-4** | 编写 7 项端到端自动化测试套件 | `tests/test_e2e_streaming.py` | 1.5 小时 | `[x]` |
| **P1-5** | 全量测试验收、勾选总表并双端推送 | `docs/project-plan.md`、`docs/phase1-plan.md` | 15 分钟 | `[x]` |

---

本地验收已通过。运行 `.venv/bin/pytest -v` 共通过 27 项测试。网关与 Mock 在 8000、8001 端口的健康检查均返回 200 和 `X-Trace-Id`。通过 `curl -N` 请求两种协议，各收到 14 帧，均包含用量帧和 `[DONE]`。第一阶段代码提交为 `ba31cdf`，已同步至 GitHub 与 Gitee 的 `main` 分支。

后续代码审查的 5 项修复均已验收，修复版在 Python 3.11 和 3.13 上各通过 36 项测试，已同步至两个远端。见[修复清单](phase1-fix.md)。

## 逐项详细设计与实施步骤

### P1-1：本地虚拟环境搭建与基础单测验证
1. 在项目根目录创建隔离虚拟环境并安装依赖：
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env
   ```
2. 运行已有单元测试验证环境可用：
   ```bash
   pytest -v tests/test_adapters.py
   ```
3. **验收标准**：`test_adapters.py` 全部通过；`uvicorn mock_upstream.server:app --port 8001` 与 `uvicorn app.main:app --port 8000` 均能正常启动且 `/healthz` 返回 `200 OK` 并携带 `X-Trace-Id` 响应头。

---

### P1-2：重构流式“首包前握手”与错误边界（核心架构升级）

#### 为什么要改？
当前 [main.py](file:///Users/xub233/LLMharness/app/main.py) 在 `body.stream == True` 时直接 `return StreamingResponse(...)`，会导致 HTTP 响应头在**连接上游之前**就被固定为 `200 OK`。一旦上游返回 `429`/`500` 或触发 TTFT 超时：
- 客户端会收到状态码 `200`（不符合 OpenAI API 规范）；
- Phase 2 的重试器与 Fallback 逻辑无法在发出响应头前拦截并切换备用 Provider。

#### 目标设计：将流式代理拆分为“握手建流”与“持续透传”两阶段
1. **在 [base.py](file:///Users/xub233/LLMharness/app/providers/base.py) 中定义 `OpenedStream` 抽象**：
   - 包含 `first_frame: bytes`（已验证拿到的第一帧 OpenAI SSE 数据）、`frames: AsyncIterator[bytes]`（后续帧迭代器）、以及 `close()` 清理协程。
   - 将 `AbstractProvider.open_stream(client, request, extra_headers)` 设计为异步握手方法：
     - 发送上游请求并等待响应头（受 `timeout_ttft` 约束）；
     - 若 `resp.status_code != 200` → 立刻 `aread()` 并关闭连接，抛出 `UpstreamError(status_code, body)`；
     - 预读取并转换**第一个有效 SSE 帧**（仍在 `timeout_ttft` 内）；若期间超时或上游断开，关闭连接并抛出异常；
     - 成功拿到首帧后返回 `OpenedStream`。
2. **更新 [openai_compat.py](file:///Users/xub233/LLMharness/app/providers/openai_compat.py) 与 [anthropic.py](file:///Users/xub233/LLMharness/app/providers/anthropic.py)**：
   - 双方统一实现 `open_stream(...)`，确保在握手阶段异常、正常结束、客户端取消三种路径下 `resp.aclose()` 100% 被调用。
   - 在流式转换过程中记录首字耗时（TTFT）与最终 `usage`（为 Phase 2 TPM 校准与 Phase 3 指标埋点预留数据）。
3. **更新 [main.py](file:///Users/xub233/LLMharness/app/main.py) 的 `/v1/chat/completions` 端点**：
   - 当 `body.stream == True` 时，先 `opened = await provider.open_stream(...)`：
     - 若抛出 `UpstreamError` → 返回对应的标准 HTTP 状态码（如 `429` / `500` / `502`）；
     - 若抛出 `asyncio.TimeoutError` / `httpx.TimeoutException` → 返回标准 HTTP `504`；
   - 握手成功后，再返回 `StreamingResponse`，先输出 `opened.first_frame`，再通过有界队列 `asyncio.Queue(maxsize=settings.stream_queue_maxsize)` 与断连监听协程持续透传后续帧。

#### 验收标准
- 流式请求遇到上游 `429`/`500` 时，客户端拿到真实 HTTP `429`/`500`（而非 `200`）；
- 流式请求遇到上游首字超时（`X-Mock-TTFT-Ms` 大于 `timeout_ttft`）时，客户端拿到真实 HTTP `504`；
- 首帧发出后遇到上游中途卡死，触发 `ReadTimeout` 并及时释放连接。

---

### P1-3：增强 Mock Upstream（支持可断言的断连与卡死测试）
在 [server.py](file:///Users/xub233/LLMharness/mock_upstream/server.py) 中补充两项能力：
1. **为 `/v1/messages`（Anthropic）补齐 `X-Mock-Stall-After` / `X-Mock-Stall-Seconds` 卡死注入**（与 `/v1/chat/completions` 保持一致）。
2. **新增内部状态计数器与 `GET /mock/stats` 接口**：
   - 维护 `active_streams`（当前正在吐字的活跃流数量）、`completed_streams`、`cancelled_streams`；
   - 进入流式生成器时 `active_streams += 1`，`finally` 中 `active_streams -= 1`；
   - 这样自动化测试可以精确断言客户端断连后 `active_streams == 0` 且 `cancelled_streams >= 1`，彻底告别肉眼看日志。

---

### P1-4：编写 7 项端到端自动化测试套件（`tests/test_e2e_streaming.py`）
使用本地独立端口启动真实 Uvicorn 测试实例（同时验证真实 TCP/HTTP/ASGI 行为，而不只是内存 mock），覆盖以下 7 个核心场景：

| 用例编号 | 测试场景 | 核心断言 |
| :--- | :--- | :--- |
| **T1** | OpenAI 非流式请求 | 状态码 `200`，JSON 符合 OpenAI Schema，含 `usage` 与 `X-Trace-Id` |
| **T2** | Anthropic 非流式请求（`claude-*`） | 状态码 `200`，`system` 成功抽离，`stop_reason` 映射为 `"stop"`，`usage` 汇总正确 |
| **T3** | OpenAI 流式 SSE 透传 | 状态码 `200`，响应头含 `text/event-stream` 与 `X-Accel-Buffering: no`，逐帧解析出完整文本、`usage` 帧与 `[DONE]` |
| **T4** | Anthropic 流式 SSE 状态机转换 | 完整把 `message_start` / `content_block_delta` / `message_delta` / `message_stop` 转为 OpenAI SSE 格式，含 `choices: []` 的 `usage` 帧与 `[DONE]` |
| **T5** | 首包前故障边界（429 / 500 / TTFT 超时） | 流式请求带 `X-Mock-Status: 429` 返回 HTTP `429`；`X-Mock-TTFT-Ms` 超阈值返回 HTTP `504` |
| **T6** | 流式 chunk 间 `ReadTimeout` | 注入 `X-Mock-Stall-After: 2` 后，网关在 `timeout_read` 内中断并输出错误帧，Mock 侧 `active_streams` 归零 |
| **T7** | 客户端中途断连止损 & 慢消费者背压 | 客户端读取 2 帧后主动关闭连接，等待 0.5 秒查 `/mock/stats` 确认 `active_streams == 0`；慢消费者场景下流式传输完整无报错且有界队列生效 |

---

### P1-5：Phase 1 收尾与双端同步
1. 运行全量测试：`pytest -v` 全部通过（0 failed）。
2. 在 [project-plan.md](file:///Users/xub233/LLMharness/docs/project-plan.md) 和本文件中勾选 Phase 1 全部完成项。
3. 提交清晰 commit 并同步推送至 **GitHub (`origin`)** 与 **Gitee (`gitee`)**，正式进入 Phase 2（Redis Lua 限流 + 三态熔断 + Fallback）。
