"""Command line entry point: ``taskloom worker|stats|requeue-dead``."""

from __future__ import annotations

import argparse
import importlib
import json
import logging
import os
import sys
from typing import List, Optional

from .app import Taskloom


def load_app(path: str) -> Taskloom:
    """Import ``package.module:attribute`` (attribute defaults to ``app``)."""
    module_name, _, attr = path.partition(":")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    app = getattr(module, attr or "app")
    if not isinstance(app, Taskloom):
        raise SystemExit(f"{path} is not a Taskloom instance")
    return app


def _queues(value: Optional[str]) -> Optional[List[str]]:
    return [q.strip() for q in value.split(",") if q.strip()] if value else None


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="taskloom", description="A small, reliable task queue on Redis.")
    sub = parser.add_subparsers(dest="command", required=True)

    worker = sub.add_parser("worker", help="run a worker")
    worker.add_argument("app", help="import path of the app, e.g. myproject.tasks:app")
    worker.add_argument("-q", "--queues", help="comma-separated queues, highest priority first")
    worker.add_argument("-c", "--concurrency", type=int, default=4)
    worker.add_argument("--burst", action="store_true", help="exit when the queues are empty")
    worker.add_argument("--loglevel", default="INFO")

    stats = sub.add_parser("stats", help="show queue sizes")
    stats.add_argument("app")

    requeue = sub.add_parser("requeue-dead", help="move dead-lettered tasks back to their queue")
    requeue.add_argument("app")
    requeue.add_argument(
        "-q", "--queue", default=None, help="queue name (defaults to the app's default queue)"
    )

    args = parser.parse_args(argv)
    app = load_app(args.app)

    if args.command == "worker":
        logging.basicConfig(
            level=args.loglevel.upper(),
            format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        )
        app.worker(queues=_queues(args.queues), concurrency=args.concurrency).run(burst=args.burst)
    elif args.command == "stats":
        print(json.dumps(app.stats(), indent=2))
    elif args.command == "requeue-dead":
        queue = args.queue or app.default_queue
        print(f"moved {app.broker.requeue_dead(queue)} task(s) back to {queue!r}")


if __name__ == "__main__":
    main()
