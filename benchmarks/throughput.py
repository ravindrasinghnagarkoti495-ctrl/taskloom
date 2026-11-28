"""Measure enqueue and processing throughput against a real Redis.

python benchmarks/throughput.py --tasks 20000 --concurrency 8
"""

from __future__ import annotations

import argparse
import os
import platform
import time

from taskloom import Taskloom


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tasks", type=int, default=10000)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--redis", default=os.environ.get("TASKLOOM_REDIS_URL", "redis://localhost:6379/0"))
    args = parser.parse_args()

    app = Taskloom(args.redis, prefix="taskloom-bench")
    app.broker.redis.flushdb()

    @app.task(name="bench.noop")
    def noop(i: int) -> int:
        return i

    start = time.perf_counter()
    results = [noop.delay(i) for i in range(args.tasks)]
    enqueue_s = time.perf_counter() - start

    start = time.perf_counter()
    app.worker(concurrency=args.concurrency, maintenance_interval=1.0).run(burst=True)
    process_s = time.perf_counter() - start

    assert results[-1].get(timeout=5) == args.tasks - 1
    app.broker.redis.flushdb()

    print(f"python {platform.python_version()} on {platform.machine()} / {platform.system()}")
    print(f"tasks:       {args.tasks}")
    print(f"concurrency: {args.concurrency}")
    print(f"enqueue:     {args.tasks / enqueue_s:,.0f} tasks/s")
    print(f"process:     {args.tasks / process_s:,.0f} tasks/s (single worker process)")


if __name__ == "__main__":
    main()
