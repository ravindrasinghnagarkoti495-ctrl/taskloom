from __future__ import annotations

import logging
import signal
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Dict, Optional, Sequence

from .message import Message

if TYPE_CHECKING:
    from .app import Task, Taskloom

log = logging.getLogger("taskloom.worker")


class Worker:
    """Pulls tasks from one or more queues and runs them on a thread pool.

    Queues are checked in the order given, so ``["critical", "default"]``
    always drains ``critical`` first.
    """

    def __init__(
        self,
        app: Taskloom,
        queues: Optional[Sequence[str]] = None,
        concurrency: int = 4,
        poll_interval: float = 0.1,
        maintenance_interval: float = 1.0,
    ) -> None:
        self.app = app
        self.broker = app.broker
        self.queues = list(queues or [app.default_queue])
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        self.maintenance_interval = maintenance_interval

        self._slots = threading.Semaphore(concurrency)
        self._pool = ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="taskloom")
        self._inflight: Dict[str, Message] = {}
        self._lock = threading.Lock()
        self._stopping = threading.Event()
        self._closed = threading.Event()
        self._last_maintenance = 0.0

        self.processed = 0
        self.failed = 0

    # -- lifecycle ----------------------------------------------------------

    def run(self, burst: bool = False) -> None:
        """Process tasks until stopped.

        With ``burst=True`` the worker exits once every queue is empty and
        nothing is running; tasks scheduled for the future are left alone.
        """
        previous_handlers = self._install_signal_handlers()
        heartbeat = threading.Thread(target=self._heartbeat, name="taskloom-heartbeat", daemon=True)
        heartbeat.start()
        log.info(
            "worker started: queues=%s concurrency=%d visibility_timeout=%ss",
            ",".join(self.queues),
            self.concurrency,
            self.broker.visibility_timeout,
        )
        try:
            self._loop(burst)
        finally:
            with self._lock:
                remaining = len(self._inflight)
            if remaining:
                log.info("waiting for %d running task(s) to finish", remaining)
            self._pool.shutdown(wait=True)
            self._closed.set()
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
            log.info("worker stopped: processed=%d failed=%d", self.processed, self.failed)

    def stop(self) -> None:
        self._stopping.set()

    def _loop(self, burst: bool) -> None:
        while not self._stopping.is_set():
            self._maintenance()
            if not self._slots.acquire(timeout=self.poll_interval):
                continue
            msg = self._reserve_next()
            if msg is None:
                self._slots.release()
                if burst and self._is_idle():
                    # Something may have become due between the last check and now.
                    if self._maintenance(force=True) == 0 and self._queues_empty():
                        return
                    continue
                self._stopping.wait(self.poll_interval)
                continue
            with self._lock:
                self._inflight[msg.id] = msg
            self._pool.submit(self._process, msg)

    def _install_signal_handlers(self) -> Dict[int, Any]:
        if threading.current_thread() is not threading.main_thread():
            return {}

        def handle(signum: int, _frame: Any) -> None:
            if self._stopping.is_set():
                raise KeyboardInterrupt
            log.info(
                "received %s, finishing running tasks (send again to force quit)", signal.Signals(signum).name
            )
            self.stop()

        return {signum: signal.signal(signum, handle) for signum in (signal.SIGINT, signal.SIGTERM)}

    # -- queue housekeeping -------------------------------------------------

    def _reserve_next(self) -> Optional[Message]:
        for queue in self.queues:
            msg = self.broker.reserve(queue)
            if msg is not None:
                return msg
        return None

    def _maintenance(self, force: bool = False) -> int:
        now = time.monotonic()
        if not force and now - self._last_maintenance < self.maintenance_interval:
            return 0
        self._last_maintenance = now
        moved = 0
        for queue in self.queues:
            moved += self.broker.promote_due(queue)
            recovered = self.broker.requeue_expired(queue)
            if recovered:
                log.warning("recovered %d task(s) with expired leases on %r", recovered, queue)
            moved += recovered
        return moved

    def _queues_empty(self) -> bool:
        return all(self.broker.redis.llen(self.broker.queue_key(q)) == 0 for q in self.queues)

    def _is_idle(self) -> bool:
        with self._lock:
            return not self._inflight

    def _heartbeat(self) -> None:
        interval = max(self.broker.visibility_timeout / 3, 0.05)
        while not self._closed.wait(interval):
            with self._lock:
                running = list(self._inflight.values())
            for msg in running:
                try:
                    self.broker.extend(msg)
                except Exception:
                    log.exception("could not extend lease for %s", msg.id)

    # -- running a task -----------------------------------------------------

    def _process(self, msg: Message) -> None:
        try:
            task = self.app.tasks.get(msg.task)
            if task is None:
                self._bury(msg, f"unknown task {msg.task!r}")
                return
            started = time.monotonic()
            try:
                result = task.fn(*msg.args, **msg.kwargs)
            except Exception as exc:
                self._handle_failure(task, msg, exc)
                return
            try:
                self.broker.ack(msg, result)
            except TypeError:
                self._bury(msg, f"TypeError: result of {task.name} is not JSON serializable")
                return
            with self._lock:
                self.processed += 1
            log.info("%s[%s] succeeded in %.3fs", task.name, msg.id, time.monotonic() - started)
        except Exception:
            # Usually Redis being unreachable. The lease will expire and the
            # message will be delivered again, so just record it.
            log.exception("internal error while handling %s", msg.id)
        finally:
            with self._lock:
                self._inflight.pop(msg.id, None)
            self._slots.release()

    def _handle_failure(self, task: Task, msg: Message, exc: Exception) -> None:
        error = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, task.retry_for) and msg.attempts < msg.max_retries:
            delay = task.backoff(msg.attempts)
            self.broker.retry(msg, delay, error)
            log.warning(
                "%s[%s] failed (%s), retry %d/%d in %.2fs",
                task.name,
                msg.id,
                error,
                msg.attempts,
                msg.max_retries,
                delay,
            )
            return
        self._bury(msg, error, traceback.format_exc())

    def _bury(self, msg: Message, error: str, tb: Optional[str] = None) -> None:
        self.broker.bury(msg, error, tb)
        with self._lock:
            self.failed += 1
        log.error("%s[%s] moved to dead-letter queue: %s", msg.task, msg.id, error)
