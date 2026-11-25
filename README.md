# LLMGatewayHarness

高并发 LLM 网关与智能路由项目（Python / FastAPI / `asyncio` / `httpx` / Redis）。

## 一键运行

```bash
docker compose up -d --build --wait
```

| 服务 | 本地地址 |
| --- | --- |
| 网关 | [http://localhost:8000/docs](http://localhost:8000/docs) |
| Mock 上游 | [http://localhost:8001/healthz](http://localhost:8001/healthz) |
| Redis | `127.0.0.1:6379` |
| Prometheus | [http://localhost:9090](http://localhost:9090) |
| Grafana | [LLM Gateway 看板](http://localhost:3000/d/llm-gateway)，默认 `admin` / `admin` |

Compose 默认启用两个网关 Worker。两者共用 Redis 配额和缓存，Prometheus 聚合两边的指标。通过 `GATEWAY_WORKERS` 调整 Worker 数，使用 `docker compose down` 停止整套服务。

## 系统架构

```mermaid
flowchart LR
    client["OpenAI SDK / curl"] --> gateway["FastAPI 网关"]
    gateway --> quota["RPM / TPM 预扣与结算"]
    quota --> route["显式模型 / auto 动态选路"]
    route --> cache["精确缓存 → 语义缓存"]
    cache -->|命中| reply["JSON / SSE 响应"]
    cache -->|未命中| retry["首帧握手 · 重试 · 熔断 · Fallback"]
    retry --> openai["OpenAI 兼容适配器"]
    retry --> anthropic["Anthropic 适配器"]
    openai --> reply
    anthropic --> reply
    quota <--> redis["Redis / 进程内降级"]
    cache <--> redis
    gateway --> metrics["JSON 日志 / Prometheus"]
    metrics --> grafana["Grafana"]
```

## 核心工程亮点

- 先验证上游首帧，再提交 HTTP 响应头。保留首帧前切备窗口，流中通过有界队列背压和断连取消释放连接。
- Redis Lua 联合检查 RPM 和 TPM，按真实用量或已输出文本结算。Redis 故障时使用内存限流，冷却后共享恢复探针。
- 精确和语义缓存按租户与请求语义隔离，完整流可回放。自动路由综合请求复杂度、熔断状态、在途数与 TTFT。

## 第四阶段实测摘要

| 场景 | 基线 | 优化 |
| --- | ---: | ---: |
| 高频 SSE 吞吐 | 253.15 QPS | 281.44 QPS |
| 高频 SSE E2E P99 | 696.95 ms | 658.90 ms |
| 流式转发层重复解码 | 7,560 次 | 0 次 |
| 超缓存上限后保留的分片 | 32 | 0 |
| 500 并发长流 E2E P99 | 6029.82 ms | 5986.14 ms |
| 慢消费者 RSS 峰值 | 198.48 MiB | 221.77 MiB |

上述测量使用同机 Mock。双 Worker 在部分短请求负载下增加吞吐，但 500 并发长流的 P99 和 RSS 高于单 Worker；慢消费者额外占用来自队列中同时保留元数据和 wire bytes。完整四场景、直连对照、命令与环境见[压测报告](docs/benchmark-report.md)。

F4-1 用同机配对复测慢消费者，RSS 峰值由 **189.547 降至 172.125 MiB**，高频 SSE 保持零二次解码。该轮高频 SSE 吞吐由 465.98 降至 454.02 QPS，E2E P99 由 137.16 升至 138.56 ms。[二次调优实测](docs/benchmark-report.md#2026-11-25--f4-1-轻量帧元数据复测)

## 文档导航

- [项目整体工程计划表（Phase 1 ~ Phase 4 进度总表）](docs/project-plan.md)
- [Phase 1 详细工程计划表（P1-1 ~ P1-5 实施细则）](docs/phase1-plan.md)
- [Phase 1 Code Review 修复清单（F1-1 ~ F1-5）](docs/phase1-fix.md)
- [Phase 2 详细工程计划表（P2-1 ~ P2-5 限流、熔断与故障转移）](docs/phase2-plan.md)
- [Phase 2 Code Review 修复清单（F2-1 ~ F2-5）](docs/phase2-fix.md)
- [Phase 3 详细工程计划表（P3-1 ~ P3-5 缓存、智能路由与可观测性）](docs/phase3-plan.md)
- [Phase 3 Code Review 修复清单（F3-1 ~ F3-6）](docs/phase3-fix.md)
- [Phase 4 详细工程计划表（P4-1 ~ P4-4 压测、调优与容器化交付）](docs/phase4-plan.md)
- [Phase 4 Code Review 修复与工程补强清单（F4-1 ~ F4-5）](docs/phase4-fix.md)
- [压测报告与复现命令](docs/benchmark-report.md)
- [开发日志](docs/development-log.md)
- [4 周开发计划表与每周后端知识大纲](docs/study-plan.md)
- [项目开发计划与学习指南](docs/learning-guide.md)
- [Week 1 深度学习手册（Markdown）](docs/week1-handbook.md)
- [Week 1 后端核心知识详解（Word）](docs/Week1-后端核心知识详解.docx)

## 项目目录结构

```text
LLMGatewayHarness/
├── .github/workflows/ci.yml    # 双版本、真实 Redis 回归与 Compose 校验
├── app/
│   ├── main.py                # HTTP 入口、连接池、流式背压和断连
│   ├── ingress.py             # 入站体积限制与可选 API Key 校验
│   ├── gateway_flow.py        # 请求路由、缓存与流式用量观测
│   ├── config.py              # 环境配置、连接池和超时参数
│   ├── schemas/
│   │   ├── openai.py          # Chat Completions 协议模型
│   │   └── sse.py             # SSE 帧及其轻量元数据
│   ├── providers/             # OpenAI 兼容和 Anthropic 上游适配
│   ├── observability/        # Trace ID、指标与结构化访问日志
│   ├── resilience/           # 限流、熔断、重试与切备
│   │   └── redis_guard.py      # Redis 共享降级冷却与恢复探针
│   ├── routing/               # 请求分级与动态选路
│   └── cache/                 # 精确缓存、语义缓存与 SSE 回放
├── mock_upstream/server.py    # 本地上游模拟与故障注入
├── deploy/                    # Prometheus 和 Grafana 配置
├── tests/                     # 单元、真实 TCP 和 Redis 测试
├── docs/                      # 阶段计划、开发日志、压测与学习资料
├── scripts/                   # 压测、剖析与容器入口
├── Dockerfile                 # 非 root 网关与 Mock 镜像
├── docker-compose.yml         # 网关、Mock、Redis、Prometheus 与 Grafana
├── pyproject.toml
├── requirements.txt
└── .env.example
```

## 网关入站配置

- `MAX_REQUEST_BODY_BYTES` 默认 2 MiB。固定长度和分块上传超过上限时均返回 HTTP 413。
- 在 `.env` 中配置 `GATEWAY_API_KEYS` 的 JSON 数组可启用鉴权。请求可使用 `X-API-Key` 或 `Authorization: Bearer <token>`。默认空数组保留本地免鉴权模式，健康和指标探针可直接访问。
- Compose 从网关的 `.env` 读取 `RATE_LIMIT_RPM`。容器自定义启动命令时，只要参数含 `app.main:app`，入口就会初始化多进程指标目录；显式设置的 `PROMETHEUS_MULTIPROC_DIR` 会保留。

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

网关默认使用 Redis 实施每租户的 RPM 和 TPM 限额。Redis 不可达时，网关切换到进程内限流。默认冷却 5 秒后只发起一次恢复探测，探测成功后新请求自动切回 Redis。用 `RATE_LIMIT_BACKEND=memory` 可以直接启动单机模式。单次请求的预扣超过 TPM 桶容量时，网关返回 HTTP 400。临时额度不足时返回 HTTP 429，并附 `Retry-After`。限流和缓存共用 Redis 时也共用故障冷却与恢复探针。阈值、重试次数和备选模型见 [.env.example](.env.example)。

Token 估算使用本地缓存的 `cl100k_base` 编码表。缓存缺失时，网关按 UTF-8 字节估算。需要预热编码表时，可在联网环境中执行 `.venv/bin/python -c 'import tiktoken; tiktoken.get_encoding("cl100k_base")'`。

## Phase 3 缓存、路由与观测

- `temperature: 0` 默认可缓存。可用 `X-Cache-Control: force` 显式开启，或用 `bypass` 跳过。精确缓存按租户、路由模型、消息和生成参数隔离。语义缓存只匹配单轮文本问答，并限制在同一系统提示和生成参数内。Redis 语义索引按作用域限制容量和清理过期成员。默认编码器使用离线字符与词特征，适合相近措辞匹配。可用 `CACHE_EMBEDDING_BACKEND=openai` 接入配置的 Embedding 模型。
- 将 `model` 设为 `auto` 或 `router:auto` 启用复杂度分级和动态选路。用 `ROUTER_SMALL_ALTERNATIVES` 和 `ROUTER_LARGE_ALTERNATIVES` 配置同等级模型，例如 JSON 数组 `["claude-peer"]`。查看 `X-Cache`、`X-Route-Tier` 和 `X-Routed-Model` 了解请求结果。
- 在已有 Mock 运行时，用 `.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000` 启动网关，使 Prometheus 容器可抓取指标。宿主机模式运行 `PROMETHEUS_CONFIG_FILE=./deploy/prometheus/prometheus.yml docker compose up -d --wait redis prometheus grafana`，打开 [本地 Grafana 看板](http://localhost:3000/d/llm-gateway)（默认 `admin` / `admin`）或 [Prometheus](http://localhost:9090)。网关在容器网络中运行时，可用 `PROMETHEUS_CONFIG_FILE` 指定使用服务名的抓取配置。
- `METRICS_MODEL_PRICES` 接受模型到 `[输入单价, 输出单价]` 的 JSON 映射，单位为美元每百万 Token。未定价模型仍会统计 Token，费用估算按零计算。请求日志包含原始模型名，Prometheus 将未配置模型归入 `other`，以限制标签数量。
