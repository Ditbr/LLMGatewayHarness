# LLMGatewayHarness

高并发 LLM 网关与智能路由项目（Python / FastAPI / `asyncio` / `httpx` / Redis）。

## 文档导航

- [项目整体工程计划表（Phase 1 ~ Phase 4 进度总表）](docs/project-plan.md)
- [Phase 1 详细工程计划表（P1-1 ~ P1-5 实施细则）](docs/phase1-plan.md)
- [Phase 1 Code Review 修复清单（F1-1 ~ F1-5）](docs/phase1-fix.md)
- [Phase 2 详细工程计划表（P2-1 ~ P2-5 限流、熔断与故障转移）](docs/phase2-plan.md)
- [Phase 2 Code Review 修复清单（F2-1 ~ F2-5）](docs/phase2-fix.md)
- [4 周开发计划表与每周后端知识大纲](docs/study-plan.md)
- [项目开发计划与学习指南](docs/learning-guide.md)
- [Week 1 深度学习手册（Markdown）](docs/week1-handbook.md)
- [Week 1 后端核心知识详解（Word）](docs/Week1-后端核心知识详解.docx)

## 项目目录结构

```text
LLMGatewayHarness/
├── app/
│   ├── main.py                 # FastAPI 入口、lifespan 全局连接池、有界队列背压与断连取消
│   ├── config.py               # 环境配置、连接池 Limits、分层超时参数
│   ├── schemas/openai.py       # 统一 OpenAI Chat Completions 请求/响应/Chunk Schema
│   ├── providers/
│   │   ├── base.py             # AbstractProvider 抽象接口与统一错误定义
│   │   ├── openai_compat.py    # OpenAI / DeepSeek 适配器（非流式 & SSE 流式）
│   │   ├── anthropic.py        # Anthropic /v1/messages 协议与 SSE 状态机转换器
│   │   └── registry.py         # 模型名到 Provider 的解析注册表
│   ├── observability/context.py# contextvars trace_id 透传
│   ├── resilience/             # Week 2：限流、熔断、重试与 Fallback
│   ├── routing/                # Week 3：智能路由
│   └── cache/                  # Week 3：精确缓存 & 语义缓存
├── mock_upstream/server.py     # 可控延迟、吐字速率与故障注入的本地 Mock 上游
├── tests/                      # 单元测试
├── docs/                       # 计划表、学习手册与 Word 文档
├── docker-compose.yml          # Redis（Week 2 起使用）
├── pyproject.toml
├── requirements.txt
└── .env.example
```

## 快速启动（Week 1 本地零成本联调）

### 1. 创建虚拟环境并安装依赖

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 2. 启动本地 Mock Upstream（端口 8001）

```bash
uvicorn mock_upstream.server:app --host 127.0.0.1 --port 8001 --reload
```

### 3. 另开终端启动 LLM 网关（端口 8000）

```bash
uvicorn app.main:app --host 127.0.0.1 --port 8000 --timeout-graceful-shutdown 10 --reload
```

### 4. 测试统一入口（OpenAI & Anthropic 双协议流式透传）

```bash
# 测试 OpenAI 协议流式透传
curl -N -X POST http://127.0.0.1:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"测试 OpenAI 流式"}]}'

# 测试 Anthropic 协议流式转换（同一入口切换 claude-* 模型）
curl -N -X POST http://127.0.0.1:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-3-5-sonnet-20241022","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"system","content":"简洁回答"},{"role":"user","content":"测试 Claude 流式"}]}'
```

## Phase 2 本地验收

从项目根目录启动 Redis，再运行包含 Redis 集成测试的完整套件。

```bash
docker compose up -d --wait redis
TEST_REDIS_URL=redis://127.0.0.1:6379/0 .venv/bin/pytest -v
```

网关默认使用 Redis 实施每租户的 RPM 和 TPM 限额。Redis 不可达时，网关切换到进程内限流。默认冷却 5 秒后只发起一次恢复探测，探测成功后新请求自动切回 Redis。用 `RATE_LIMIT_BACKEND=memory` 可以直接启动单机模式。单次请求的预扣超过 TPM 桶容量时，网关返回 HTTP 400。临时额度不足时返回 HTTP 429，并附 `Retry-After`。阈值、重试次数和备选模型见 [.env.example](.env.example)。

Token 估算使用本地缓存的 `cl100k_base` 编码表。缓存缺失时，网关按 UTF-8 字节估算。需要预热编码表时，可在联网环境中执行 `.venv/bin/python -c 'import tiktoken; tiktoken.get_encoding("cl100k_base")'`。
