# Phase 4 详细工程计划表：高并发压测、性能剖析调优与全栈容器化交付

> **阶段起点**：基于已双端同步的 Phase 1 ~ Phase 3 冻结基线（提交 `44f03f8`，Python 3.11 / 3.13 下含真实 Docker Redis 共 93 项测试全绿，三轮 Code Review 修复项全部关闭）。
>
> **阶段目标**：把已经稳定的功能代码打磨成**具备可复现量化压测数据、真实性能调优前后对比、一条命令全栈拉起、以及高辨识度简历/面试展示门面**的完整交付物。

---

## 任务总览

| 编号 | 任务名称 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- |
| **P4-1** | 编写可复现自动化压测套件（4 大压测场景 + RSS/FD/延迟采集） | `scripts/loadtest.py`、`tests/test_loadtest_smoke.py` | `[x]` |
| **P4-2** | 性能剖析（`cProfile` / `tracemalloc`）与量化调优对比（含 SSE 二次解码消除） | `app/providers/`、`app/gateway_flow.py`、`app/main.py`、`docs/benchmark-report.md` | `[x]` |
| **P4-3** | 生产级 `Dockerfile` 与 5 服务全栈 `docker-compose.yml` 一键编排与冒烟验收 | `Dockerfile`、`.dockerignore`、`docker-compose.yml`、`deploy/prometheus/` | `[x]` |
| **P4-4** | 架构图、实测压测报告摘要入 `README.md`，全量回归并双端交付 | `README.md`、`docs/project-plan.md`、`docs/phase4-plan.md`、`docs/development-log.md` | `[x]` |

---

四个场景及直连对照已完成。高频 SSE 为 253.15 → 281.44 QPS，慢消费者 RSS 峰值为 198.48 → 221.77 MiB，各次 Mock 活跃流均回到 0。Python 3.11 和 3.13 各通过 100 项测试，五服务容器与多 Worker 指标聚合已实测。完整数据和命令见[压测报告](benchmark-report.md)。

## 逐项详细设计与验收标准

### P4-1：可复现自动化压测套件（`scripts/loadtest.py`）

编写零额外二进制依赖的异步压测工具（直接复用 `.venv` 中的 `httpx` + `asyncio`），支持通过命令行切换场景、并发度、持续时间/总请求数，并输出**结构化 JSON + Markdown 汇总表**：

1. **核心采集指标**：
   - 吞吐与成功率：总请求数、成功率、状态码分布、QPS、流式输出吞吐（chunks/s 或 tokens/s）。
   - 分位延迟：**TTFT P50 / P95 / P99**、**TPOT P50 / P95 / P99**、**E2E P50 / P95 / P99**；并在场景 A 中提供 `--direct-upstream` 对比模式，报告同负载的网关 E2E 与直连 Mock 分位差，作为端到端附加延迟的观测值。
   - 进程资源与防泄漏核验：采样网关进程 **RSS 内存峰值与回落值**、打开文件描述符数（`lsof` / `ps`），压测结束后自动查询 `GET /mock/stats` 断言 **`active_streams == 0`**。
2. **四大核心压测场景**：

| 场景 | 压测参数与流量画像 | 核心验证目标 |
| :--- | :--- | :--- |
| **场景 A：短文本高 QPS 吞吐** | 并发 `50 / 100 / 200`，非流式 + 短流式，`X-Mock-TTFT-Ms: 0`，`X-Mock-Chunk-Interval-Ms: 0` | 测出网关纯转发 QPS 上限与 P50/P95/P99 附加延迟（Overhead） |
| **场景 B：高并发长流式 SSE** | 并发 `300 ~ 500+`（受本机 `ulimit -n` 与单机双端端口约束可配置至 `1000`），Mock TTFT `100ms`、间隔 `50ms`、高频分片 | 观测大量并发长连接下的 TTFT P99、RSS 内存峰值、事件循环稳定性与收尾连接 100% 回收 |
| **场景 C：慢消费者背压混合压测** | 并发流式请求中混入慢消费者（每读 1 帧 `sleep(0.1)`），Mock 吐出较大文本块 | 验证有界队列 `stream_queue_maxsize` 锁死单连接内存上限，网关 RSS 保持平稳不 OOM |
| **场景 D：缓存降本 + 故障注入混合压测** | 50% 可缓存请求（`temperature=0`）+ 20% 主路由 `X-Mock-OpenAI-Status: 503` 注入 | 量化缓存命中对整体 TTFT P95 与 QPS 的提升，验证熔断 + Fallback 在并发压力下可用性 > 99% |

3. **防退化测试**：在 `tests/test_loadtest_smoke.py` 中补充轻量冒烟测试，验证压测脚本的分位数统计、场景编排与 JSON/Markdown 报告输出正常。

---

### P4-2：性能剖析（Profiling）与量化调优对比

> **原则**：所有优化数据必须来自**同一台机器、同一套 Mock 配置、相同随机种子/参数**的真实前后对比运行，绝不估算或编造数字。

1. **采集优化前基线（Baseline）**：
   - 在单 Worker 默认配置下分别运行场景 A / B / C / D，保存基线结果，并用 `cProfile` / `tracemalloc`（若本机支持可辅以 `py-spy`）采集高频 SSE 转发的 CPU 热点函数 Top 10 与内存分配热点。
2. **重点实施 3 项可量化工程优化**：
   - **优化 1（兑现总计划备忘）：消除流式热路径二次 SSE JSON 解码**
     - **现状**：`OpenAICompatProvider._frames` 和 `AnthropicProvider._frames` 在转发每帧时已经完成了一次 JSON 解析/构造；随后帧进入 `tracked_send` 时，`StreamCapture.observe()` 又调用 `parse_sse_data()` 对同一帧执行了第二次 `orjson.loads()`。
     - **优化方案**：在内部流式帧传递结构（如轻量 `StreamFrame` 或旁路元数据结构）中直接复用上游解析出的增量文本、`finish_reason`、`model` 与可缓存标志（保留 `bytes` 回退兼容路径不破坏外部/单测接口），消除热路径重复 JSON 解析；量化记录高频 SSE 场景下优化前后的 CPU 占比、QPS 与 P99 变化。
   - **优化 2（连接池与多 Worker 调优）**：
     - 对比单 Worker 默认参数 vs 调优 `httpx.Limits`（`max_connections`、`max_keepalive_connections`）+ `uvicorn --loop uvloop --http httptools --workers 2/4`（配合 Docker Redis 共享限流与缓存状态）在场景 A / B 下的 QPS、P99 与 RSS 内存变化；验证多 Worker 下 Redis 分布式限流与缓存共享行为准确。
   - **优化 3（内存与日志热路径收敛）**：
     - 确认当 `StreamCapture.cacheable == False` 时立刻清空 `self.parts` 释放聚合列表内存（避免大响应超过 `MAX_CACHE_BYTES` 或遇到非标准字段后仍持有旧分片）；
     - 确认容器/多 Worker 环境下访问日志与 Uvicorn 日志互不干扰、保持严格单行 JSON 输出。
3. **沉淀正式压测报告（`docs/benchmark-report.md`）**：
   - 记录测试硬件/系统/Python 版本/命令参数、4 大场景完整基线与调优对比表、内存与泄漏核验结果（`active_streams == 0`、`tracemalloc` 快照），以及关键调优结论。

---

### P4-3：生产级容器化与 5 服务全栈一键编排

1. **新增 `.dockerignore` 与生产级 `Dockerfile`**：
   - 基于 `python:3.12-slim`（或 `3.11-slim`），先拷贝 `pyproject.toml` / `requirements.txt` 安装依赖以最大化构建层缓存，再拷贝业务代码；
   - 使用非 root 用户运行，配置 `HEALTHCHECK` 检查 `/healthz`；
   - 同一镜像通过不同启动命令同时服务 `gateway`（`uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 2 --loop uvloop --http httptools --timeout-graceful-shutdown 10`）与 `mock-upstream`（`uvicorn mock_upstream.server:app --host 0.0.0.0 --port 8001`）。
2. **升级全栈 [docker-compose.yml](file:///Users/xub233/LLMharness/docker-compose.yml)**：
   - 编排全部 5 个服务：`redis`、`mock-upstream`、`gateway`、`prometheus`、`grafana`；
   - 配置 `depends_on` + `condition: service_healthy`，确保 `gateway` 在 `redis` 和 `mock-upstream` 健康就绪后再启动；
   - 新增 `deploy/prometheus/prometheus.docker.yml`（抓取容器网络内 `gateway:8000`），同时保留原 `deploy/prometheus/prometheus.yml`（`host.docker.internal:8000`）以兼容宿主机开发模式。
3. **容器全栈冒烟验证**：
   - 执行 `docker compose config --quiet` 与 `docker compose up -d --build`；
   - 验证 5 个容器全部 `healthy` / `running`，向 `http://127.0.0.1:8000` 实测 OpenAI/Anthropic 流式请求、Exact/Semantic 缓存命中、`model="auto"` 分级路由、Redis 分布式限流，并验证 Prometheus 目标状态为 `UP`、Grafana 看板可查到实时数据；
   - 验收完成后执行 `docker compose down` 清理容器。

---

### P4-4：终极门面整理、全量回归与双端交付

1. **完善 [README.md](file:///Users/xub233/LLMharness/README.md)**：
   - 补齐清晰的 **Mermaid 系统架构图**（展示请求从入口 → 限流 → 路由 → 两级缓存 → 重试/熔断/Fallback → 双协议流式适配 → 可观测性的完整链路）；
   - 加入 **Docker Compose 一键全栈启动指南**（含 Grafana 看板访问地址）；
   - 嵌入来自 `docs/benchmark-report.md` 的**实测压测与调优对比核心表格**；
   - 精炼“核心工程亮点”章节，方便面试官快速抓住项目含金量。
2. **全量回归与双端同步**：
   - 在 Python 3.13 与 Python 3.11（含真实 Docker Redis）下跑通全量 `pytest -v`（原有 93 项 + 新增压测冒烟与优化回归测试 100% 通过）；
   - 勾选 [project-plan.md](file:///Users/xub233/LLMharness/docs/project-plan.md) 与本文件全部完成项，将完整压测、调优与全栈验证过程写入 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)；
   - 提交并双端推送至 **GitHub (`origin`)** 与 **Gitee (`gitee`)**，用 `git ls-remote` 核对双端版本一致。

实现提交 `b2f95b0` 已同步至 GitHub 和 Gitee；两端 `main` 均已通过 `git ls-remote` 核对。
