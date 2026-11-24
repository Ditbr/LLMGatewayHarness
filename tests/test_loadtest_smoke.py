from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

from scripts.loadtest import parser, percentiles, workload
from test_resilience import gateway as gateway


def test_percentiles_use_nearest_rank_and_empty_samples():
    assert percentiles(list(range(1, 101))) == {"p50": 50, "p95": 95, "p99": 99}
    assert percentiles([]) == {"p50": None, "p95": None, "p99": None}


def test_workloads_mix_sample_types_deterministically():
    cli = parser()
    samples = [workload(cli.parse_args(["--scenario", "A"]), i) for i in range(4)]
    assert [item.body["stream"] for item in samples] == [True, False, True, False]
    samples = [workload(cli.parse_args(["--scenario", "D"]), i) for i in range(10)]
    assert sum("temperature" in item.body for item in samples) == 5
    assert sum("X-Mock-OpenAI-Status" in item.headers for item in samples) == 2
    slow = [workload(cli.parse_args(["--scenario", "C"]), i) for i in range(4)]
    assert sum(bool(item.slow_seconds) for item in slow) == 1
    assert slow[0].headers["X-Mock-Chunk-Bytes"] == "32768"


async def test_loadtest_cli_against_live_gateway(gateway, tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts/loadtest.py"
    raw = tmp_path / "load.json"
    table = tmp_path / "load.md"
    async with gateway() as (client, mock, _):
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            str(script),
            "--url",
            str(client.base_url),
            "--mock-url",
            mock,
            "--concurrency",
            "4",
            "--requests",
            "8",
            "--json",
            str(raw),
            "--markdown",
            str(table),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            _, errors = await asyncio.wait_for(child.communicate(), 15)
        finally:
            if child.returncode is None:
                child.terminate()
                await child.wait()
    assert child.returncode == 0, errors.decode()
    report = json.loads(raw.read_text())
    assert report["successes"] == report["requests"] == 8
    assert report["ttft_ms"]["p99"] > 0
    assert report["tpot_ms"]["p50"] >= 0
    assert report["mock_drained"]
    assert "| TTFT (ms) |" in table.read_text()
