#!/usr/bin/env python3
"""Profile a single local gateway worker until SIGINT/SIGTERM."""

from __future__ import annotations

import argparse
import cProfile
import pstats
import signal
import tracemalloc
from pathlib import Path

import uvicorn


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--port", type=int, default=8000)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--mode", choices=("cpu", "memory"), required=True)
    args = cli.parse_args()
    # Uvicorn replays captured shutdown signals after the server exits.
    signal.signal(signal.SIGTERM, lambda *_: None)
    signal.signal(signal.SIGINT, lambda *_: None)
    server = uvicorn.Server(
        uvicorn.Config(
            "app.main:app",
            host="127.0.0.1",
            port=args.port,
            log_level="warning",
            access_log=False,
            loop="uvloop",
            http="httptools",
        )
    )
    if args.mode == "cpu":
        profiler = cProfile.Profile()
        try:
            profiler.runcall(server.run)
        finally:
            profiler.dump_stats(str(args.output.with_suffix(".prof")))
            with args.output.open("w") as handle:
                pstats.Stats(profiler, stream=handle).sort_stats("tottime").print_stats(10)
    else:
        tracemalloc.start(5)
        before = tracemalloc.take_snapshot()
        try:
            server.run()
        finally:
            current, peak = tracemalloc.get_traced_memory()
            after = tracemalloc.take_snapshot()
            with args.output.open("w") as handle:
                print(f"current_bytes={current} peak_bytes={peak}", file=handle)
                for entry in after.compare_to(before, "lineno")[:10]:
                    print(entry, file=handle)


if __name__ == "__main__":
    main()
