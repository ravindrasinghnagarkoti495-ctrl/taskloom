class TaskloomError(Exception):
    """Base class for all taskloom errors."""


class TaskFailed(TaskloomError):
    """Raised by ``AsyncResult.get()`` when the task ended in the dead-letter queue."""

    def __init__(self, task_id: str, error: str) -> None:
        super().__init__(f"task {task_id} failed: {error}")
        self.task_id = task_id
        self.error = error
