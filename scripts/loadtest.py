#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import subprocess
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

ENDPOINT = "/v1/chat/completions"
_MIB = 1024 * 1024


def percentiles(values: list[float]) -> dict[str, float | None]:
    ordered = sorted(values)
    return {
        f"p{p}": round(ordered[math.ceil(len(ordered) * p / 100) - 1], 3) if ordered else None
        for p in (50, 95, 99)
    }


@dataclass(frozen=True)
class Workload:
    body: dict[str, Any]
    headers: dict[str, str]
    slow_seconds: float = 0.0


def workload(args: argparse.Namespace, sequence: int) -> Workload:
    slot = sequence + args.seed
    scenario = args.scenario
    streaming = (
        scenario != "A" or args.a_mode == "stream" or (args.a_mode == "mixed" and slot % 2 == 0)
    )
    headers = {"X-Mock-TTFT-Ms": "0", "X-Mock-Chunk-Interval-Ms": "0"}
    body: dict[str, Any] = {
        "model": "gpt-4o-mini",
        "stream": streaming,
        "messages": [{"role": "user", "content": "Summarize ASGI in one line."}],
    }
    slow = 0.0
    if scenario == "B":
        headers.update(
            {
                "X-Mock-TTFT-Ms": "100",
                "X-Mock-Chunk-Interval-Ms": "50",
                "X-Mock-Chunk-Count": str(args.chunks or 30),
            }
        )
    elif scenario == "C":
        headers.update(
            {
                "X-Mock-Chunk-Count": str(args.chunks or 96),
                "X-Mock-Chunk-Bytes": str(args.chunk_bytes),
            }
        )
        slow = args.slow_delay if slot % 4 == 0 else 0.0
    elif scenario == "D":
        if slot % 2 == 0:
            body["temperature"] = 0
        if slot % 5 == 0:
            headers["X-Mock-OpenAI-Status"] = "503"
        if args.bypass_cache:
            headers["X-Cache-Control"] = "bypass"
    elif args.chunks:
        headers["X-Mock-Chunk-Count"] = str(args.chunks)
    if streaming:
        body["stream_options"] = {"include_usage": True}
    return Workload(body, headers, slow)


@dataclass
class Result:
    elapsed_ms: float
    status: int | None
    stream: bool
    success: bool = False
    ttft_ms: float | None = None
    tpot_ms: float | None = None
    chunks: int = 0
    tokens: int = 0
    content_bytes: int = 0
    cache: str = "NONE"
    error: str = ""


async def send_one(client: httpx.AsyncClient, target: str, spec: Workload) -> Result:
    start = time.perf_counter()
    result = Result(0, None, spec.body["stream"])
    try:
        async with client.stream("POST", target, json=spec.body, headers=spec.headers) as response:
            result.status = response.status_code
            result.cache = response.headers.get("X-Cache", "NONE")
            if response.status_code != 200:
                await response.aread()
            elif not result.stream:
                await response.aread()
                value = response.json()
                result.success = bool(value.get("choices"))
                result.tokens = (value.get("usage") or {}).get("completion_tokens", 0)
            else:
                await read_sse(response, start, result, spec.slow_seconds)
    except (httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError) as exc:
        result.error = type(exc).__name__
        result.success = False
    result.elapsed_ms = (time.perf_counter() - start) * 1000
    return result


async def read_sse(response: httpx.Response, start: float, result: Result, slow: float) -> None:
    fields = []
    last_output_ms = 0.0
    done = False
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            fields.append(line[5:].removeprefix(" "))
            continue
        if line or not fields:
            continue
        payload = "\n".join(fields)
        fields.clear()
        if payload == "[DONE]":
            done = True
            continue
        frame = json.loads(payload)
        if error := frame.get("error"):
            result.error = str(error.get("type", "SSEError"))
        for choice in frame.get("choices") or []:
            content = (choice.get("delta") or {}).get("content")
            if isinstance(content, str) and content:
                last_output_ms = (time.perf_counter() - start) * 1000
                if result.ttft_ms is None:
                    result.ttft_ms = last_output_ms
                result.chunks += 1
                result.content_bytes += len(content.encode("utf-8"))
        if usage := frame.get("usage"):
            result.tokens = usage.get("completion_tokens", 0)
        if slow:
            await asyncio.sleep(slow)
    if result.chunks > 1:
        result.tpot_ms = (last_output_ms - result.ttft_ms) / (result.chunks - 1)
    result.success = done and not result.error
    if not done and not result.error:
        result.error = "MissingDone"


def _command(args: list[str]) -> str:
    try:
        result = subprocess.run(args, capture_output=True, text=True, check=False, timeout=5)
        return result.stdout
    except (OSError, subprocess.TimeoutExpired):
        return ""


def process_sample(root: int) -> dict[str, float | int | None]:
    rows = {}
    for line in _command(["ps", "-ax", "-o", "pid=,ppid=,rss="]).splitlines():
        columns = line.split()
        if len(columns) == 3 and all(column.isdecimal() for column in columns):
            pid, parent, rss = map(int, columns)
            rows[pid] = (parent, rss)
    if root not in rows:
        return {"rss_mib": None, "fds": None}
    pids = {root}
    while children := {pid for pid, (parent, _) in rows.items() if parent in pids} - pids:
        pids.update(children)
    rss = round(sum(rows[pid][1] for pid in pids) / 1024, 3)
    try:
        fds = sum(len(os.listdir(f"/proc/{pid}/fd")) for pid in pids)
    except OSError:
        output = _command(["lsof", "-nP", "-p", ",".join(map(str, sorted(pids))), "-Ff"])
        fds = (
            sum(line[1:].isdigit() for line in output.splitlines() if line.startswith("f"))
            if output
            else None
        )
    return {"rss_mib": rss, "fds": fds}


def summarize(results: list[Result], elapsed: float) -> dict[str, Any]:
    successful = [result for result in results if result.success]
    return {
        "requests": len(results),
        "successes": len(successful),
        "success_rate": round(len(successful) / len(results), 6) if results else 0,
        "elapsed_s": round(elapsed, 3),
        "qps": round(len(results) / elapsed, 3) if elapsed else 0,
        "status_counts": dict(Counter(str(item.status or "network_error") for item in results)),
        "errors": dict(Counter(item.error for item in results if item.error)),
        "cache_status": dict(Counter(item.cache for item in results)),
        "e2e_ms": percentiles([item.elapsed_ms for item in successful]),
        "stream_e2e_ms": percentiles([item.elapsed_ms for item in successful if item.stream]),
        "nonstream_e2e_ms": percentiles(
            [item.elapsed_ms for item in successful if not item.stream]
        ),
        "ttft_ms": percentiles([item.ttft_ms for item in successful if item.ttft_ms is not None]),
        "tpot_ms": percentiles([item.tpot_ms for item in successful if item.tpot_ms is not None]),
        "chunks_s": round(sum(item.chunks for item in successful) / elapsed, 3) if elapsed else 0,
        "tokens_s": round(sum(item.tokens for item in successful) / elapsed, 3) if elapsed else 0,
        "content_mib": round(sum(item.content_bytes for item in successful) / _MIB, 3),
    }


async def _stats(client: httpx.AsyncClient, base: str) -> dict:
    response = await client.get(base.rstrip("/") + "/mock/stats")
    response.raise_for_status()
    return response.json()


async def run(args: argparse.Namespace) -> dict[str, Any]:
    limits = httpx.Limits(
        max_connections=args.concurrency, max_keepalive_connections=args.concurrency
    )
    target = args.mock_url if args.direct_upstream else args.url
    target = target.rstrip("/") + ENDPOINT
    pid = args.pid
    before = await asyncio.to_thread(process_sample, pid) if pid else None
    samples = [before] if before else []
    results: list[Result] = []
    started = 0
    async with httpx.AsyncClient(limits=limits, timeout=args.timeout, trust_env=False) as client:
        mock_before = await _stats(client, args.mock_url)
        if mock_before["active_streams"] != 0:
            raise RuntimeError("Mock already has active streams; use a dedicated test instance")
        start = time.perf_counter()

        async def worker() -> None:
            nonlocal started
            while (args.requests is None or started < args.requests) and (
                args.duration is None or time.perf_counter() - start < args.duration
            ):
                sequence = started
                started += 1
                results.append(await send_one(client, target, workload(args, sequence)))

        async def sample_resources():
            while True:
                samples.append(await asyncio.to_thread(process_sample, pid))
                await asyncio.sleep(args.sample_interval)

        sampler = asyncio.create_task(sample_resources()) if pid else None
        try:
            await asyncio.gather(*(worker() for _ in range(args.concurrency)))
        finally:
            if sampler:
                sampler.cancel()
                await asyncio.gather(sampler, return_exceptions=True)
        elapsed = time.perf_counter() - start

        drain_deadline = time.monotonic() + args.drain_wait
        mock_after = await _stats(client, args.mock_url)
        while mock_after["active_streams"] and time.monotonic() < drain_deadline:
            await asyncio.sleep(0.1)
            mock_after = await _stats(client, args.mock_url)
        # Sample after the HTTPX load-generator connections have closed.
    metrics = summarize(results, elapsed)
    if pid:
        await asyncio.sleep(args.resource_settle)
        after = await asyncio.to_thread(process_sample, pid)

        def peak(field):
            return max(
                (sample[field] for sample in samples if sample[field] is not None), default=None
            )

        metrics["resources"] = {
            "process_tree_pid": pid,
            "before": before,
            "peak": {"rss_mib": peak("rss_mib"), "fds": peak("fds")},
            "after": after,
            "samples": len(samples),
        }
    return {
        "scenario": args.scenario,
        "target": target,
        "concurrency": args.concurrency,
        "seed": args.seed,
        "workload": {
            key: getattr(args, key)
            for key in (
                "requests",
                "duration",
                "a_mode",
                "chunks",
                "chunk_bytes",
                "slow_delay",
                "bypass_cache",
            )
        },
        **metrics,
        "mock_before": mock_before,
        "mock_after": mock_after,
        "mock_drained": mock_after["active_streams"] == 0,
    }


def markdown(report: dict[str, Any]) -> str:
    lines = [
        f"## Scenario {report['scenario']} · concurrency {report['concurrency']}",
        "",
        "| Metric | P50 | P95 | P99 |",
        "| --- | ---: | ---: | ---: |",
    ]
    for key, label in (
        ("ttft_ms", "TTFT (ms)"),
        ("tpot_ms", "TPOT per output chunk (ms)"),
        ("e2e_ms", "E2E (ms)"),
        ("stream_e2e_ms", "Stream E2E (ms)"),
        ("nonstream_e2e_ms", "Non-stream E2E (ms)"),
    ):
        formatted = ["—" if value is None else str(value) for value in report[key].values()]
        lines.append("| " + " | ".join([label, *formatted]) + " |")
    lines.extend(
        [
            "",
            f"- Requests {report['requests']} · success {report['success_rate']:.2%} · QPS {report['qps']}",
            f"- Output {report['chunks_s']} chunks/s · {report['tokens_s']} tokens/s · {report['content_mib']} MiB",
            f"- Mock active streams after drain {report['mock_after']['active_streams']}",
        ]
    )
    if resources := report.get("resources"):
        lines.extend(
            ["", "| Process tree | Before | Peak | After |", "| --- | ---: | ---: | ---: |"]
        )
        for key in ("rss_mib", "fds"):
            lines.append(
                "| "
                + " | ".join(
                    [key, *(str(resources[phase][key]) for phase in ("before", "peak", "after"))]
                )
                + " |"
            )
    return "\n".join(lines) + "\n"


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(
        description="Run repeatable benchmarks against a local LLMHarness and its Mock."
    )
    cli.add_argument("--scenario", choices="ABCD", default="A")
    cli.add_argument("--url", default="http://127.0.0.1:8000")
    cli.add_argument("--mock-url", default="http://127.0.0.1:8001")
    cli.add_argument("--concurrency", type=int, default=50)
    cli.add_argument("--requests", type=int)
    cli.add_argument("--duration", type=float)
    cli.add_argument("--seed", type=int, default=42)
    cli.add_argument("--a-mode", choices=("mixed", "stream", "nonstream"), default="mixed")
    cli.add_argument(
        "--direct-upstream", action="store_true", help="Send scenario A directly to Mock."
    )
    cli.add_argument(
        "--direct-result", type=Path, help="Compare with a scenario A direct JSON report."
    )
    cli.add_argument("--chunks", type=int, help="Override the number of Mock output chunks.")
    cli.add_argument("--chunk-bytes", type=int, default=32768)
    cli.add_argument("--slow-delay", type=float, default=0.1)
    cli.add_argument(
        "--bypass-cache", action="store_true", help="Disable cache in scenario D for the control."
    )
    cli.add_argument("--pid", type=int, help="Sample the gateway or direct Mock process tree.")
    cli.add_argument("--timeout", type=float, default=30)
    cli.add_argument("--sample-interval", type=float, default=0.5)
    cli.add_argument("--resource-settle", type=float, default=0.3)
    cli.add_argument("--drain-wait", type=float, default=5)
    cli.add_argument("--min-success-rate", type=float, default=0.99)
    cli.add_argument("--json", type=Path)
    cli.add_argument("--markdown", type=Path)
    return cli


def main() -> int:
    cli = parser()
    args = cli.parse_args()
    if args.requests is None and args.duration is None:
        args.requests = 500
    if (
        not 1 <= args.concurrency <= 1000
        or (args.requests is not None and args.requests < 1)
        or (args.duration is not None and (not math.isfinite(args.duration) or args.duration <= 0))
        or ((args.direct_upstream or args.direct_result) and args.scenario != "A")
        or (args.direct_result and args.direct_upstream)
        or not 0 <= args.min_success_rate <= 1
        or not 1 <= args.chunk_bytes <= 65536
        or (args.chunks is not None and not 1 <= args.chunks <= 1000)
        or any(
            not math.isfinite(value) or value <= 0 for value in (args.timeout, args.sample_interval)
        )
        or any(
            not math.isfinite(value) or value < 0
            for value in (args.drain_wait, args.resource_settle, args.slow_delay)
        )
        or (args.pid is not None and args.pid <= 0)
    ):
        cli.error("Invalid limits or options; direct comparison is available only for scenario A")
    report = asyncio.run(run(args))
    if args.direct_result:
        direct = json.loads(args.direct_result.read_text())
        comparison = ("scenario", "concurrency", "seed", "workload")
        if any(report[field] != direct[field] for field in comparison):
            cli.error("Direct report must use the same workload")
        report["gateway_overhead_e2e_ms"] = {
            percentile: round(value - direct["e2e_ms"][percentile], 3)
            if value is not None and direct["e2e_ms"][percentile] is not None
            else None
            for percentile, value in report["e2e_ms"].items()
        }
    if args.json:
        args.json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    rendered = markdown(report)
    if overhead := report.get("gateway_overhead_e2e_ms"):
        rendered += (
            "\n- E2E percentile differences vs direct Mock (ms) " + json.dumps(overhead) + "\n"
        )
    if args.markdown:
        args.markdown.write_text(rendered)
    print(rendered, end="")
    return 0 if report["mock_drained"] and report["success_rate"] >= args.min_success_rate else 1


if __name__ == "__main__":
    raise SystemExit(main())
