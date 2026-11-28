from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Optional

from .exceptions import TaskFailed

if TYPE_CHECKING:
    from .broker import Broker


class AsyncResult:
    """Handle to a task that was sent to the queue."""

    def __init__(self, task_id: str, broker: Broker) -> None:
        self.id = task_id
        self._broker = broker

    def __repr__(self) -> str:
        return f"<AsyncResult {self.id} {self.status}>"

    @property
    def status(self) -> str:
        """``pending`` until a worker finishes it, then ``success`` or ``failed``."""
        outcome = self._broker.get_result(self.id)
        return "pending" if outcome is None else str(outcome["status"])

    def ready(self) -> bool:
        return self.status != "pending"

    def get(self, timeout: Optional[float] = None, poll_interval: float = 0.05) -> Any:
        """Block until the task finishes and return its value.

        Raises ``TaskFailed`` if the task was dead-lettered and ``TimeoutError``
        if ``timeout`` seconds pass first.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            outcome = self._broker.get_result(self.id)
            if outcome is not None:
                if outcome["status"] == "success":
                    return outcome["result"]
                raise TaskFailed(self.id, outcome["error"])
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"task {self.id} did not finish within {timeout}s")
            time.sleep(poll_interval)
