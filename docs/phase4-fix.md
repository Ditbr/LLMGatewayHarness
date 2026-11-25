# Phase 4 Code Review 修复与工程补强清单（Fix Plan）

> 基于提交 `b2f95b0` / `bc9249b` 的第四阶段代码审查与生产化评估整理。主线聚焦 **5 项高 ROI 收口与加固（`F4-1` ~ `F4-5`）**，另附 3 项可选进阶加分项（`OPT-1` ~ `OPT-3`）供按余力选用。

---

## 修复与补强总览

| 编号 | 优先级 | 事项说明 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **F4-1** | **P1** | `StreamFrame` 轻量元数据改造，消除慢消费者队列双份 32 KiB 驻留（闭合 RSS `+23 MiB` 调优闭环） | `app/schemas/sse.py`、`app/providers/openai_compat.py`、`app/providers/anthropic.py`、`app/cache/models.py`、`app/gateway_flow.py`、`tests/test_stream_optimization.py`、`docs/benchmark-report.md` | `[x]` |
| **F4-2** | **P2** | Docker 入口匹配加固（兼容 `python -m uvicorn` / 前置参数）与 Compose 移除覆盖 `.env` 的 `RATE_LIMIT_RPM` 默认值 | `scripts/docker-entrypoint.sh`、`docker-compose.yml` | `[x]` |
| **F4-3** | **P2** | 网关安全两条底线：入站请求体大小上限（`413`）与可选 API Key 鉴权开关（`401`） | `app/config.py`、`.env.example`、`app/main.py`、`tests/test_security.py` | `[x]` |
| **F4-4** | **P2** | 新增 GitHub Actions CI 工作流（自带 `redis:7-alpine` 跑通全部 100+ 测试、Ruff 与 Compose 校验） | `.github/workflows/ci.yml` | `[x]` |
| **F4-5** | **P3** | 更新 `README.md` 目录树、文档导航与二次调优压测摘要，全量双版本复测并双端同步 | `README.md`、`docs/phase4-fix.md`、`docs/development-log.md` | `[x]` |

---

## 逐项问题分析与修改方案

### F4-1（P1）：`StreamFrame` 轻量元数据改造，解决慢消费者 RSS 上升

- **问题位置**：
  - [sse.py](file:///Users/xub233/LLMharness/app/schemas/sse.py#L10-L22)
  - [gateway_flow.py](file:///Users/xub233/LLMharness/app/gateway_flow.py#L132-L168)
  - [openai_compat.py](file:///Users/xub233/LLMharness/app/providers/openai_compat.py#L101-L102)、[anthropic.py](file:///Users/xub233/LLMharness/app/providers/anthropic.py#L166-L176)、[models.py](file:///Users/xub233/LLMharness/app/cache/models.py#L90-L106)
- **根因与风险**：
  - Phase 4 实测中，场景 C（48 路 × 96 块 × 32 KiB 慢消费者）优化版 RSS 峰值从 `198.48 MiB` 升至 `221.77 MiB`（`tracemalloc` 从 `38.65` 升至 `43.69 MiB`）。
  - 原因是 `StreamFrame(wire, event)` 在有界队列积压期间同时持有了 `wire`（32 KiB 字节串）与完整的 `event: dict`（内含整份重复的 32 KiB Python `str` 与嵌套字典对象），导致单帧在队列中的内存占用翻倍。
- **修复方案**：
  1. 在 [sse.py](file:///Users/xub233/LLMharness/app/schemas/sse.py) 中新增极轻量元数据对象（如 `@dataclass(frozen=True, slots=True)` 的 `FrameMeta`），字段仅包含 `StreamCapture` 真正所需的标量：
     - `model: str | None`
     - `finish_reason: str | None`
     - `content_bytes: int`（UTF-8 字节数）
     - `output_chunks: int`（可判断有无输出，也能保留多 choice 的块计数）
     - `cacheable_delta: bool`（是否满足单 choice、index=0、仅含 role/content、无 logprobs）
     - `content_text: str | None`（**仅当当前请求可缓存且未超上限时保留，或在不可缓存流中直接置 `None` 丢弃重复大字符串！**）
  2. 在 `OpenAICompatProvider`、`AnthropicProvider` 与 `replay_cached_sse` 构造 `StreamFrame` 时，直接从已解析的 `event` 提取 `FrameMeta`（不再把整个 `event: dict` 挂在 `StreamFrame` 上长期驻留队列）；
     - **关键细节**：若 `open_stream` 获知当前请求不需要缓存聚合（或可由 `StreamFrame` 在不可缓存路径丢弃 `content_text`，仅保留 `content_bytes`），慢消费者队列中的每帧仅额外增加几十字节的 `slots` 元数据，彻底消除 32 KiB 文本双份拷贝。
  3. 保留 `StreamCapture.observe()` 对普通 `bytes` 帧回退调用 `parse_sse_data()` 的兼容分支。
- **验证与复测**：
  - 在 [test_stream_optimization.py](file:///Users/xub233/LLMharness/tests/test_stream_optimization.py) 验证 `StreamFrame` 不持有原始完整 `event` 字典、高频 SSE 二次解码仍为 `0` 次；
  - 同参数重跑场景 C（慢消费者）与高频 SSE（50 并发 × 300 请求 × 60 块），将二次调优后的 RSS 峰值与 QPS/P99 数据补录进 [benchmark-report.md](file:///Users/xub233/LLMharness/docs/benchmark-report.md)，形成完整的“发现退化 → 定位根因 → 瘦身拉回基线”调优闭环。

---

### F4-2（P2）：Docker 启动脚本与 Compose 配置加固

- **问题位置**：
  - [docker-entrypoint.sh](file:///Users/xub233/LLMharness/scripts/docker-entrypoint.sh#L4-L8)
  - [docker-compose.yml](file:///Users/xub233/LLMharness/docker-compose.yml#L28-L36)
- **根因与修复方案**：
  1. **入口脚本健壮匹配**：当前仅精确匹配 `[ "${1:-}" = uvicorn ] && [ "${2:-}" = app.main:app ]`，若通过 `python -m uvicorn app.main:app` 或把 `--workers 2` 写在 `app.main:app` 前面会静默跳过 `PROMETHEUS_MULTIPROC_DIR` 初始化。改为遍历参数检查是否包含 `app.main:app` 且未显式传入 `PROMETHEUS_MULTIPROC_DIR` 时自动创建临时目录：
     ```sh
     case " $* " in
         *" app.main:app "*)
             if [ -z "${PROMETHEUS_MULTIPROC_DIR:-}" ]; then
                 PROMETHEUS_MULTIPROC_DIR="$(mktemp -d /tmp/llmharness-metrics.XXXXXXXX)"
                 export PROMETHEUS_MULTIPROC_DIR
             fi
             ;;
     esac
     ```
  2. **修复 Compose 覆盖 `.env` 的陷阱**：删除 [docker-compose.yml](file:///Users/xub233/LLMharness/docker-compose.yml#L35) 中的 `RATE_LIMIT_RPM: "${RATE_LIMIT_RPM:-60}"`（保留通过 `env_file: .env` 或显式 `RATE_LIMIT_RPM` 传入，默认值已由 `Settings` 设为 `60`），避免用户在 `.env` 中自定义的 `RATE_LIMIT_RPM` 被 Compose 默认值静默覆盖。
- **验证**：执行 `docker compose config --quiet` 并验证在 `.env` 修改 `RATE_LIMIT_RPM` 后容器内生效，以及前置参数启动 `uvicorn --workers 2 app.main:app` 仍正常初始化 `PROMETHEUS_MULTIPROC_DIR`。

---

### F4-3（P2）：补齐网关安全两条底线（请求体限额 `413` + 可选鉴权 `401`）

- **配置扩展**（[config.py](file:///Users/xub233/LLMharness/app/config.py) & [.env.example](file:///Users/xub233/LLMharness/.env.example)）：
  - `max_request_body_bytes: int = Field(default=2 * 1024 * 1024, gt=0)`（默认 2 MiB，防恶意超大包打爆内存与分词器）。
  - `gateway_api_keys: list[str] = Field(default_factory=list)`（默认空列表表示不强制鉴权，保持所有既有测试与本地开发零门槛；配置非空列表时启用白名单鉴权）。
- **实现方案**（可在纯 ASGI 中间件中实现，零侵入业务路由）：
  1. **请求体大小防护**：对 `POST /v1/chat/completions` 先校验 `Content-Length` 头（超限直接返回 `HTTP 413 Payload Too Large`），同时包装 `receive()` 累计实际读取字节数以防 chunked 请求绕过 `Content-Length`，超限时立即中止并返回 `413`。
  2. **可选 API Key 鉴权**：当 `settings.gateway_api_keys` 非空时，校验 `POST /v1/chat/completions` 的 `X-API-Key` 或 `Authorization: Bearer <token>`（使用 `hmac.compare_digest` 恒定时间比对防时序侧信道），不匹配时直接返回 `HTTP 401 Unauthorized`（`/healthz` 与 `/metrics` 不受影响）。
- **新增测试（`tests/test_security.py`）**：
  - 超过 `max_request_body_bytes` 的普通请求与 chunked 请求均返回 `413`，不触发上游调用；
  - 开启 `gateway_api_keys` 后，无 Key / 错 Key 返回 `401`，合法 Key（`X-API-Key` 与 `Bearer` 均支持）返回 `200`；默认空配置时免鉴权兼容。

---

### F4-4（P2）：接入 GitHub Actions CI 工作流（`.github/workflows/ci.yml`）

- **目标**：每次 `push` / `pull_request` 到 `main` 自动执行完整验证，避免“仅靠本地手动跑测试”。
- **工作流设计**：
  - 矩阵覆盖 Python `3.11` 与 `3.13`（或单 3.12 + 3.11 下限校验）；
  - 配置 GitHub Actions `services.redis`（`image: redis:7-alpine`，带 `redis-cli ping` healthcheck），自动注入 `TEST_REDIS_URL=redis://127.0.0.1:6379/0` 跑通包含真实 Redis 的全部测试；
  - 执行步骤：`pip install -r requirements.txt ruff` → `ruff check app mock_upstream scripts tests` → `pytest -v` → `docker compose config --quiet`。

---

### F4-5（P3）：门面文档收尾、全量回归与双端交付

1. **完善 [README.md](file:///Users/xub233/LLMharness/README.md)**：
   - 在 `## 文档导航` 补齐 [benchmark-report.md](file:///Users/xub233/LLMharness/docs/benchmark-report.md)、[phase4-fix.md](file:///Users/xub233/LLMharness/docs/phase4-fix.md) 与 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)；
   - 更新 `## 项目目录结构`，清理早期 `# Week 2 / Week 3` 占位注释，补全 `app/gateway_flow.py`、`app/schemas/sse.py`、`app/resilience/redis_guard.py`、`deploy/`、`.github/workflows/ci.yml`；
   - 更新实测摘要表，补充 `F4-1` 二次调优后的慢消费者 RSS 对比数字；如已验证，也可补充一次场景 A/50 长时稳态（`--duration 10`）结果消除短样本抖动说明。
2. **全量双版本验收**：
   - 带真实 Docker Redis 在 Python `3.13` 与 `3.11` 下跑通全部测试（100% 通过，0 skipped）；
   - 通过 `ruff check`、`docker compose config --quiet`、`git diff --check`；
   - 勾选本文件 `F4-1 ~ F4-5`，将完整修复与二次实测结果追加至 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)，提交并双端推送至 GitHub 与 Gitee。

---

## 可选进阶加分项（按余力选用，不阻塞封板）

| 编号 | 能力方向 | 核心价值与简要实现思路 |
| :--- | :--- | :--- |
| **OPT-1** | `GET /v1/models` 端点 + OpenAI SDK 兼容测试 | 返回网关当前支持的模型清单（含 `auto` / 大小模型 / 备选模型），并补充使用官方 `openai.AsyncOpenAI` 直连网关的兼容测试，方便接 Cursor / Open WebUI 等现成客户端 |
| **OPT-2** | 精确缓存 Singleflight（防缓存击穿合并回源） | 对非流式可缓存请求的同一 `exact_key`，在进程内维护在途 `asyncio.Future`，并发 MISS 合并为 1 次上游调用，其余等待共享结果（经典高并发后端面试亮点） |
| **OPT-3** | Anthropic `tool_calls` 与 `thinking` 流式增量映射 | 扩展 [anthropic.py](file:///Users/xub233/LLMharness/app/providers/anthropic.py) 处理 `content_block_start(tool_use)`、`input_json_delta` 与 `thinking_delta`，透传为 OpenAI `delta.tool_calls` 与 `reasoning_content` |

## 本次验收

慢消费者配对实测 RSS 峰值由 189.547 降至 172.125 MiB，高频 SSE 保持零二次解码。详见[压测报告](benchmark-report.md)。

Python 3.11.18 和 3.13.18 各通过 110 项测试，包含真实 Redis。Docker 实测覆盖命令参数前置、模块启动、目录显式配置和容器从 `.env` 读取 RPM。CI 通过本地 actionlint 校验。

设备授权已解除 GitHub 工作流推送限制。GitHub 与 Gitee 的 `main` 均已同步至验收版本 `4741a83`。托管 CI 在 Python 3.11 和 3.13 下各通过 110 项测试，并验证了 Ruff 和 Compose 配置。[GitHub Actions 验收记录](https://github.com/Ditbr/LLMGatewayHarness/actions/runs/45522638303)
