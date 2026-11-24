# Phase 1 Code Review 修复清单（Fix Plan）

> 基于提交 `ba31cdf`（`feat: verify upstream streams before committing gateway responses`）的代码审查结果整理。按优先级逐项修复并补充单测，全部通过后完成 `P1-5` 双端同步。

---

## 修复项总览

| 编号 | 优先级 | 问题描述 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **F1-1** | **P1** | 未传 `stream_options` 时 `OpenAICompatProvider` 仍向下游输出 `choices: []` 用量帧 | `app/providers/openai_compat.py`、`tests/test_adapters.py` | `[x]` |
| **F1-2** | **P2** | 非流式路径未将上游非法 JSON / Schema 校验失败归一化为 `UpstreamError(502)` | `app/providers/openai_compat.py`、`app/providers/anthropic.py`、`tests/test_adapters.py` | `[x]` |
| **F1-3** | **P3** | `ProxyStreamResponse._proxy` 的响应头已发送标志置位略早于真实 `http.response.start` | `app/main.py`、`tests/test_e2e_streaming.py` | `[x]` |
| **F1-4** | **P3** | Python 最低版本声明与实际 `TimeoutError` / `str.removeprefix` 语义对齐 | `pyproject.toml` | `[x]` |
| **F1-5** | **P3** | 收尾未暂存文档改动、勾选 `P1-5` 并双端同步推送 | `README.md`、`docs/phase1-plan.md`、`docs/phase1-fix.md` | `[x]` |

---

## 逐项问题分析与修改方案

### F1-1（P1）：对齐 `stream_options` 缺省时的下游 `usage` 帧行为

- **问题位置**：[openai_compat.py](file:///Users/xub233/LLMharness/app/providers/openai_compat.py#L70) 对比 [anthropic.py](file:///Users/xub233/LLMharness/app/providers/anthropic.py#L200)
- **现状代码**：
  ```python
  # app/providers/openai_compat.py:70
  include_usage = request.stream_options is None or request.stream_options.include_usage
  ```
- **根因与风险**：
  1. 在官方 OpenAI Chat Completions 规范中，当客户端未传 `stream_options`（即 `stream_options is None`）时，流式响应**不会**包含末尾 `choices: []` 的附加用量 chunk；很多未开启 `include_usage` 的客户端会直接访问 `chunk["choices"][0]`，收到空 `choices` 会触发 `IndexError`。
  2. 当前 `AnthropicProvider` 使用的是 `if request.stream_options and request.stream_options.include_usage:`，导致同一网关下 OpenAI 与 Anthropic 两个适配器在 `stream_options=None` 时行为不一致。
- **修复方案**：
  - 保留 `_build_payload` 中向上游强制注入 `payload["stream_options"] = {"include_usage": True}` 的逻辑（确保网关内部始终能拿到 `stats.usage` 供 Phase 2 TPM 事后校准使用）；
  - 将 `_frames` 第 70 行改为：
    ```python
    include_usage = bool(request.stream_options and request.stream_options.include_usage)
    ```
- **新增测试**：
  - 在 [test_adapters.py](file:///Users/xub233/LLMharness/tests/test_adapters.py) 的 `test_stream_stats_without_usage_frame` 中增加 `stream_options=None` 参数化用例，验证两家 Provider 在 `stream_options=None` 和 `include_usage=False` 两种情况下：
    1. 下游均**不会**收到 `"choices":[]` 帧；
    2. `opened.stats.usage.total_tokens` 依然被准确记录。

---

### F1-2（P2）：非流式 `chat_completion` 响应解析异常归一化为 `502`

- **问题位置**：
  - [openai_compat.py](file:///Users/xub233/LLMharness/app/providers/openai_compat.py#L62)
  - [anthropic.py](file:///Users/xub233/LLMharness/app/providers/anthropic.py#L112-L138)
- **根因与风险**：
  - 流式路径已将 `orjson.JSONDecodeError`、`ValidationError`、`KeyError`/`TypeError`/`ValueError` 统一转为 `UpstreamError(502, ...)`；
  - 但非流式 `chat_completion` 直接裸调 `resp.json()` 和 `ChatCompletionResponse.model_validate(...)`。若上游代理网关在故障时返回 `200 OK` + HTML 错误页或残缺 JSON，会直接抛出未捕获的 `ValueError` / `ValidationError` 导致网关返回 `500 Internal Server Error`，且 Phase 2 的熔断器无法将其识别为上游故障（`UpstreamError`）。
- **修复方案**：
  - 在两家 Provider 的 `chat_completion` 中捕获 `(ValueError, ValidationError, KeyError, TypeError)`（或统一使用 `orjson.loads(resp.content)`），统一抛出 `UpstreamError(502, "Invalid upstream response payload", provider=self.name)`。
- **新增测试**：
  - 在 [test_adapters.py](file:///Users/xub233/LLMharness/tests/test_adapters.py) 中新增 `test_nonstream_invalid_json_or_schema_raises_502`，覆盖 OpenAI 与 Anthropic 返回 `200 OK` 但内容为非法 JSON 或缺失必要字段时均稳定抛出 `UpstreamError(502)`。

---

### F1-3（P3）：精确追踪 ASGI `http.response.start` 发送状态

- **问题位置**：[main.py](file:///Users/xub233/LLMharness/app/main.py#L176-L203)
- **现状代码**：
  ```python
  started = True
  await response.stream_response(send)
  ```
- **根因与风险**：
  - `started = True` 在真正发出 `http.response.start` 之前置位。若 `timeout_total` 恰好在 `open_stream` 刚返回、`stream_response` 尚未完成 `send({"type": "http.response.start", ...})` 的极窄窗口到期，`except` 分支会走 `else` 直接发送 `http.response.body`，违反 ASGI 消息顺序并引发服务器协议异常。
- **修复方案**：
  - 包装 `send` 回调，在观测到 `message["type"] == "http.response.start"` 成功发出时才将 `headers_sent` 置为 `True`：
    ```python
    headers_sent = False

    async def tracked_send(message: Message) -> None:
        nonlocal headers_sent
        await send(message)
        if message["type"] == "http.response.start":
            headers_sent = True
    ```
  - 将 `tracked_send` 传给 `response.stream_response(tracked_send)`，并在异常处理分支中依据 `if not headers_sent:` 决定是返回标准错误 JSON 响应还是追加末尾 SSE 错误帧。
- **验证要求**：
  - 现有 `test_handshake_failure`、`test_read_timeout_after_first_frame`、`test_total_timeout_includes_handshake` 全部保持通过，并可补一条 `timeout_total` 在握手阶段耗尽时返回 HTTP `504` JSON 的单测。

---

### F1-4（P3）：对齐 `pyproject.toml` 的 Python 版本约束

- **问题位置**：[pyproject.toml](file:///Users/xub233/LLMharness/pyproject.toml#L6)
- **根因**：
  - 当前代码直接捕获内置 `TimeoutError` 处理 `anyio.fail_after` 与 `asyncio.wait_for` 超时（Python 3.11 将 `asyncio.TimeoutError` 合并为内置 `TimeoutError`），且开发与测试环境运行在 Python `3.13`。
- **修复方案**：
  - 将 `requires-python = ">=3.9"` 更新为 `requires-python = ">=3.11"`，使声明的兼容边界与真实代码语义一致。

---

### F1-5（P3）：收尾验收与 GitHub / Gitee 双端同步（对应 `P1-5`）

1. 执行 `.venv/bin/pytest -v`，确认全部原有及新增测试 100% 通过。
2. 更新 [phase1-plan.md](file:///Users/xub233/LLMharness/docs/phase1-plan.md)（勾选 `P1-5`）与本文件（勾选 `F1-1 ~ F1-5`），并将 [README.md](file:///Users/xub233/LLMharness/README.md) 中的导航链接一并暂存提交。
3. 同步推送至双远端：
   ```bash
   git push origin main
   git push gitee main
   ```

**验收结果。** Python 3.11.18 与 3.13.18 均通过全部 36 项测试。修复提交 `39f9c6e` 已推送到 GitHub 和 Gitee，两个远端的 `main` 均已核对。详见[开发日志](development-log.md)。
