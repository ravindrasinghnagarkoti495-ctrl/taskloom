from __future__ import annotations

import functools
import os
import random
import time
from datetime import datetime
from typing import Any, Callable, Dict, Optional, Sequence, Tuple, Type, Union, overload

import redis

from .broker import Broker
from .message import Message
from .result import AsyncResult

DEFAULT_REDIS_URL = "redis://localhost:6379/0"


class Task:
    """A registered function that can run now (``task(...)``) or on a worker (``task.delay(...)``)."""

    def __init__(
        self,
        app: Taskloom,
        fn: Callable[..., Any],
        name: str,
        queue: str,
        max_retries: int,
        retry_backoff: float,
        retry_backoff_max: float,
        retry_for: Tuple[Type[BaseException], ...],
    ) -> None:
        self.app = app
        self.fn = fn
        self.name = name
        self.queue = queue
        self.max_retries = max_retries
        self.retry_backoff = retry_backoff
        self.retry_backoff_max = retry_backoff_max
        self.retry_for = retry_for
        functools.update_wrapper(self, fn)

    def __repr__(self) -> str:
        return f"<Task {self.name} queue={self.queue}>"

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.fn(*args, **kwargs)

    def delay(self, *args: Any, **kwargs: Any) -> AsyncResult:
        return self.apply_async(args, kwargs)

    def apply_async(
        self,
        args: Sequence[Any] = (),
        kwargs: Optional[Dict[str, Any]] = None,
        *,
        countdown: Optional[float] = None,
        eta: Union[datetime, float, None] = None,
        queue: Optional[str] = None,
    ) -> AsyncResult:
        """Send the task to a queue.

        ``countdown`` runs it that many seconds from now; ``eta`` runs it at a
        given time (``datetime`` or unix timestamp).
        """
        msg = Message(
            task=self.name,
            args=list(args),
            kwargs=dict(kwargs or {}),
            queue=queue or self.queue,
            max_retries=self.max_retries,
        )
        run_at = eta.timestamp() if isinstance(eta, datetime) else eta
        if countdown is not None:
            run_at = time.time() + countdown
        self.app.broker.enqueue(msg, eta=run_at)
        return AsyncResult(msg.id, self.app.broker)

    def backoff(self, attempt: int) -> float:
        """Seconds to wait before retry number ``attempt + 1``.

        Exponential with "full jitter": a random value between 0 and
        ``min(retry_backoff_max, retry_backoff * 2**attempt)``, so a burst of
        failures does not retry in lock-step.
        """
        ceiling = min(self.retry_backoff_max, self.retry_backoff * (2**attempt))
        return random.uniform(0, ceiling)


class Taskloom:
    """The application object: holds the Redis connection and the task registry.

    >>> app = Taskloom("redis://localhost:6379/0")
    >>> @app.task
    ... def add(x, y):
    ...     return x + y
    """

    def __init__(
        self,
        redis_url: Optional[str] = None,
        *,
        client: Optional[redis.Redis] = None,
        prefix: str = "taskloom",
        default_queue: str = "default",
        visibility_timeout: float = 30.0,
        result_ttl: int = 86400,
    ) -> None:
        if client is None:
            url = redis_url or os.environ.get("TASKLOOM_REDIS_URL", DEFAULT_REDIS_URL)
            client = redis.Redis.from_url(url)
        self.default_queue = default_queue
        self.broker = Broker(client, prefix, visibility_timeout, result_ttl)
        self.tasks: Dict[str, Task] = {}

    @overload
    def task(self, fn: Callable[..., Any]) -> Task: ...

    @overload
    def task(
        self,
        fn: None = None,
        *,
        name: Optional[str] = None,
        queue: Optional[str] = None,
        max_retries: int = 3,
        retry_backoff: float = 1.0,
        retry_backoff_max: float = 300.0,
        retry_for: Tuple[Type[BaseException], ...] = (Exception,),
    ) -> Callable[[Callable[..., Any]], Task]: ...

    def task(
        self,
        fn: Optional[Callable[..., Any]] = None,
        *,
        name: Optional[str] = None,
        queue: Optional[str] = None,
        max_retries: int = 3,
        retry_backoff: float = 1.0,
        retry_backoff_max: float = 300.0,
        retry_for: Tuple[Type[BaseException], ...] = (Exception,),
    ) -> Union[Task, Callable[[Callable[..., Any]], Task]]:
        """Register a function as a task. Works as ``@app.task`` or ``@app.task(...)``."""

        def register(func: Callable[..., Any]) -> Task:
            task = Task(
                app=self,
                fn=func,
                name=name or f"{func.__module__}.{func.__qualname__}",
                queue=queue or self.default_queue,
                max_retries=max_retries,
                retry_backoff=retry_backoff,
                retry_backoff_max=retry_backoff_max,
                retry_for=retry_for,
            )
            self.tasks[task.name] = task
            return task

        return register(fn) if fn is not None else register

    def worker(self, queues: Optional[Sequence[str]] = None, concurrency: int = 4, **options: Any) -> Any:
        from .worker import Worker

        return Worker(self, queues=queues, concurrency=concurrency, **options)

    def result(self, task_id: str) -> AsyncResult:
        return AsyncResult(task_id, self.broker)

    def stats(self) -> Dict[str, Dict[str, int]]:
        return self.broker.stats()
