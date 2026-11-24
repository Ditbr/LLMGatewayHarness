# Phase 2 Code Review 修复清单（Fix Plan）

> 基于提交 `3326734` / `a634270` 的第二阶段代码审查结果整理。按优先级逐项修复并补充单测与集成测试，验证通过后同步推送至 GitHub 与 Gitee。

---

## 修复项总览

| 编号 | 优先级 | 问题描述 | 涉及文件 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **F2-1** | **P1** | 流式已发首帧后触发 `timeout_total`，未记入熔断失败（半开探针也不会重开熔断器） | `app/main.py`、`tests/test_resilience.py` | `[x]` |
| **F2-2** | **P2** | `FailOpenRateLimiter` 在 Redis 丢包挂起时缺少降级冷却窗口，导致每请求都承担超时惩罚 | `app/resilience/rate_limiter.py`、`app/config.py`、`.env.example`、`app/main.py`、`tests/test_resilience.py` | `[x]` |
| **F2-3** | **P2** | 单次请求预扣超过整个 TPM 桶容量时仍返回误导性的 `429` + `Retry-After: 1` | `app/resilience/rate_limiter.py`、`app/resilience/gateway.py`、`app/main.py`、`tests/test_resilience.py` | `[x]` |
| **F2-4** | **P3** | `Reservation.observe_frame` 与 `CircuitBreaker.release` 防御性边界加固 | `app/resilience/gateway.py`、`app/resilience/circuit_breaker.py`、`tests/test_resilience.py` | `[x]` |
| **F2-5** | **P3** | 全量复测（含真实 Redis + Python 3.11/3.13）、更新日志并双端推送 | `docs/phase2-fix.md`、`docs/development-log.md`、`README.md` | `[x]` |

---

## 逐项问题分析与修改方案

### F2-1（P1）：流式总超时（`timeout_total`）记入熔断器失败

- **问题位置**：[main.py](file:///Users/xub233/LLMharness/app/main.py#L287-L303)
- **现状代码**：
  ```python
  except GATEWAY_ERRORS as exc:
      if not headers_sent:
          await _upstream_failure(exc)(scope, receive, send)
      else:
          with anyio.move_on_after(self.settings.timeout_write):
              await send({"type": "http.response.body", "body": _stream_error(exc)})
  finally:
      if breaker is not None and permit is not None:
          if stream_error is not None and counts_as_failure(stream_error):
              breaker.record_failure(permit)
          else:
              breaker.release(permit)
  ```
- **根因与风险**：
  - 当流式响应已经发出首帧（`headers_sent == True`），后续在 `response.stream_response(tracked_send)` 中因 `asyncio.timeout_at(deadline)` 触发 `TimeoutError` 时，该异常直接打断响应流，不会经过 `_bounded_sse_stream` 的 `on_error` 回调（`producer` 收到的是 `CancelledError`），因此 `stream_error` 保持 `None`。
  - 进入 `except GATEWAY_ERRORS as exc:` 发送 SSE 错误帧后未设置 `stream_error = exc`，导致 `finally` 误调 `breaker.release(permit)`，不仅无法统计上游慢速“滴水”拖满总超时的故障，更会导致 `HALF_OPEN` 流式探针在总超时时静默释放而不是重开熔断器。
- **修复方案**：
  - 在 `except GATEWAY_ERRORS as exc:` 中回填流内异常：
    ```python
    except GATEWAY_ERRORS as exc:
        if breaker is not None and permit is not None and stream_error is None:
            stream_error = exc
        if not headers_sent:
            ...
    ```
- **新增测试**：
  - 在 [test_resilience.py](file:///Users/xub233/LLMharness/tests/test_resilience.py) 中新增 `test_stream_total_timeout_opens_circuit`（以及半开探针场景）：设置 `timeout_read` 大于单个 chunk 间隔、但 `timeout_total` 短于完整流时长，验证流式首帧后触发 `TimeoutError` 时：
    1. 客户端收到 `TimeoutError` SSE 错误帧；
    2. 对应 Provider 的熔断器状态转为 `CircuitState.OPEN`（且半开探针重开熔断器）。

---

### F2-2（P2）：为 `FailOpenRateLimiter` 增加 Redis 异常冷却窗口

- **问题位置**：[rate_limiter.py](file:///Users/xub233/LLMharness/app/resilience/rate_limiter.py#L143-L163)
- **根因与风险**：
  - 当 Redis 出现网络黑洞丢包或响应卡死（而非快速 TCP RST）时，当前实现每次 `acquire()` 都会先等待 `redis_timeout`（默认 `0.25s`）超时后再切回内存桶。高并发场景下会导致所有请求集体附加 250ms 延迟，并同时堆积大量等待超时的 Redis 连接。
- **修复方案**：
  - 在 [config.py](file:///Users/xub233/LLMharness/app/config.py) 新增 `redis_degrade_cooldown_seconds: float = Field(default=5.0, ge=0)`（同步补充至 [.env.example](file:///Users/xub233/LLMharness/.env.example)）。
  - 在 `FailOpenRateLimiter` 中支持可注入单调时钟 `clock: Callable[[], float] = time.monotonic` 与 `cooldown_seconds: float = 5.0`：
    - `primary.acquire` 发生 `(RedisError, OSError)` 时记录 `_degraded_until = clock() + cooldown_seconds` 并切至 `fallback`；
    - 冷却期内（`clock() < _degraded_until`）直接零延迟走 `fallback`，不再触碰 Redis；
    - 冷却期满后放行单个探测请求（可用标志位防并发惊群探测），探测成功则清除降级状态恢复 Redis，失败则延长下一个冷却周期。
- **新增测试**：
  - 在 [test_resilience.py](file:///Users/xub233/LLMharness/tests/test_resilience.py) 中新增 `test_fail_open_skips_redis_during_cooldown_and_recovers`：注入可控时钟与计数器，验证冷却期内后续并发请求不会重复访问故障 Redis，推进时钟过冷却期后自动探活恢复。

---

### F2-3（P2）：区分“单请求预扣超过整个 TPM 桶容量”的不可重试错误

- **问题位置**：
  - [rate_limiter.py](file:///Users/xub233/LLMharness/app/resilience/rate_limiter.py#L69-L84)
  - [rate_limiter.py](file:///Users/xub233/LLMharness/app/resilience/rate_limiter.py#L108-L115)
  - [gateway.py](file:///Users/xub233/LLMharness/app/resilience/gateway.py#L21-L24) & [main.py](file:///Users/xub233/LLMharness/app/main.py#L140-L146)
- **根因与风险**：
  - 当单个请求的预扣额 `reserved > rate_limit_tpm` 时，无论等多久都不可能被令牌桶放行；但当前 `wait` 计算因 `min(tokens, tpm) - entry.tpm` 截断得出 `1` 秒，返回 `HTTP 429` + `Retry-After: 1`，导致按 `Retry-After` 自动重试的客户端陷入死循环。
- **修复方案**：
  - 在 `GatewayResilience.reserve`（或 `RateLimitDecision`）中前置校验 `reserved > self.settings.rate_limit_tpm`（或在限流器内部标识 `exceeds_capacity=True` / `retry_after=0`）；
  - 针对超过单请求最大 TPM 容量的请求，直接返回明确的不可重试错误（如 `HTTP 400` 或 `413`，且**不附带** `Retry-After: 1`），错误信息写明 `Requested token budget exceeds tenant TPM capacity`。
- **新增测试**：
  - 在 [test_resilience.py](file:///Users/xub233/LLMharness/tests/test_resilience.py) 中新增端到端用例，验证当 `max_tokens` 导致预扣超过 `rate_limit_tpm` 时返回 `400`（或 `413`）且不带 `Retry-After`，同时不消耗 RPM/TPM 配额、不访问上游。

---

### F2-4（P3）：防御性边界加固与 Phase 4 性能记录

- **位置 1**：[gateway.py](file:///Users/xub233/LLMharness/app/resilience/gateway.py#L39)
  - 将 `for choice in event.get("choices", []):` 改为 `for choice in (event.get("choices") or []):`，防止上游显式返回 `"choices": null` 时抛出 `TypeError`。
- **位置 2**：[circuit_breaker.py](file:///Users/xub233/LLMharness/app/resilience/circuit_breaker.py#L83-L88)
  - 用在途许可集合代替探针计数。释放时只移除对应许可，重复释放同一许可也不会减少其他探针的占用。
- **Phase 4 性能备忘（本次无需重构）**：
  - 当前 `tracked_send` 每次发送 SSE 帧都会调用 `Reservation.observe_frame()` 做一次二次 `orjson.loads()`，后续可在 Phase 4 压测剖析中量化其开销并作为优化对比案例。

---

### F2-5（P3）：全量验证与双端交付

1. 启动临时 Redis 容器（或 `docker compose up -d redis`）并在 Python 3.13 与 Python 3.11 下分别运行全量测试（带 `TEST_REDIS_URL`），确保原有 62 项及新增测试 100% 通过。
2. 执行 `git diff --check`、勾选本文件 `F2-1 ~ F2-5`，并将本次修复与验证结果追加至 [development-log.md](file:///Users/xub233/LLMharness/docs/development-log.md)。
3. 提交并同步推送至 **GitHub (`origin`)** 与 **Gitee (`gitee`)**，再用 `git ls-remote` 核对双端版本一致。

**验收结果。** Python 3.13.18 与 3.11.18 各通过 69 项测试，包含真实 Docker Redis 7.4.12。超 TPM 容量的请求返回 HTTP 400，Redis 降级冷却默认 5 秒。详见[开发日志](development-log.md)。

修复提交 `1a75ac1` 已推送至 GitHub 与 Gitee，两个远端的 `main` 均已用 `git ls-remote` 核对。
