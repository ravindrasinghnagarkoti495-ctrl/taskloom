import threading
import time

import pytest

from conftest import drain
from taskloom import TaskFailed


def test_task_runs_and_returns_result(app):
    @app.task
    def add(x, y):
        return x + y

    result = add.delay(2, 3)
    assert result.status == "pending"

    drain(app)

    assert result.get(timeout=1) == 5
    assert result.status == "success"
    assert app.stats()["default"] == {"ready": 0, "inflight": 0, "scheduled": 0, "dead": 0}


def test_task_can_still_be_called_directly(app):
    @app.task
    def double(x):
        return x * 2

    assert double(4) == 8
    assert app.stats() == {}


def test_kwargs_and_custom_queue(app):
    @app.task(queue="emails")
    def greet(name, greeting="hi"):
        return f"{greeting} {name}"

    result = greet.apply_async(["ravi"], {"greeting": "hello"})
    assert app.stats()["emails"]["ready"] == 1

    drain(app, queues=["emails"])
    assert result.get(timeout=1) == "hello ravi"


def test_countdown_waits_until_due(app):
    @app.task
    def ping():
        return "pong"

    result = ping.apply_async(countdown=60)
    assert app.stats()["default"]["scheduled"] == 1

    drain(app)
    assert result.status == "pending"

    # Pretend a minute has passed.
    app.broker.redis.zadd(app.broker.scheduled_key("default"), {result.id: time.time() - 1})
    drain(app)
    assert result.get(timeout=1) == "pong"


def test_failed_task_is_retried_then_succeeds(app):
    calls = []

    @app.task(max_retries=3, retry_backoff=0)
    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("temporary")
        return "ok"

    result = flaky.delay()
    drain(app)

    assert result.get(timeout=1) == "ok"
    assert len(calls) == 3


def test_task_is_dead_lettered_after_max_retries(app):
    calls = []

    @app.task(max_retries=2, retry_backoff=0)
    def always_fails():
        calls.append(1)
        raise RuntimeError("boom")

    result = always_fails.delay()
    drain(app)

    assert len(calls) == 3  # first try + 2 retries
    with pytest.raises(TaskFailed, match="RuntimeError: boom"):
        result.get(timeout=1)
    assert app.stats()["default"]["dead"] == 1


def test_only_listed_exceptions_are_retried(app):
    calls = []

    @app.task(max_retries=5, retry_backoff=0, retry_for=(ConnectionError,))
    def bad_input():
        calls.append(1)
        raise ValueError("not retryable")

    result = bad_input.delay()
    drain(app)

    assert len(calls) == 1
    assert result.status == "failed"


def test_dead_letters_can_be_requeued(app):
    should_fail = [True]

    @app.task(max_retries=0)
    def sometimes():
        if should_fail[0]:
            raise RuntimeError("down")
        return "recovered"

    result = sometimes.delay()
    drain(app)
    assert result.status == "failed"

    should_fail[0] = False
    assert app.broker.requeue_dead("default") == 1
    drain(app)
    assert result.get(timeout=1) == "recovered"


def test_unknown_task_goes_to_dead_letter(app):
    from taskloom import Message

    msg = Message(task="does.not.exist")
    app.broker.enqueue(msg)
    drain(app)

    with pytest.raises(TaskFailed, match="unknown task"):
        app.result(msg.id).get(timeout=1)


def test_non_json_result_is_reported_as_failure(app):
    @app.task
    def returns_object():
        return object()

    result = returns_object.delay()
    drain(app)
    with pytest.raises(TaskFailed, match="not JSON serializable"):
        result.get(timeout=1)


def test_expired_lease_is_delivered_again(app):
    """A worker that dies mid-task must not lose the task."""
    app.broker.visibility_timeout = 0.05

    @app.task
    def important():
        return "done"

    result = important.delay()
    crashed = app.broker.reserve("default")  # taken, then the "worker" vanishes
    assert crashed is not None
    assert app.stats()["default"]["inflight"] == 1

    time.sleep(0.1)
    app.broker.visibility_timeout = 5
    drain(app)

    assert result.get(timeout=1) == "done"


def test_heartbeat_keeps_long_tasks_leased(app):
    app.broker.visibility_timeout = 0.3
    runs = []

    @app.task
    def slow():
        runs.append(1)
        time.sleep(1)
        return "finished"

    result = slow.delay()
    drain(app)

    assert result.get(timeout=1) == "finished"
    assert len(runs) == 1  # never redelivered while it was still running


def test_queues_are_drained_in_priority_order(app):
    order = []

    @app.task(queue="low")
    def low(i):
        order.append(("low", i))

    @app.task(queue="high")
    def high(i):
        order.append(("high", i))

    for i in range(3):
        low.delay(i)
        high.delay(i)

    drain(app, queues=["high", "low"], concurrency=1)
    assert order == [("high", 0), ("high", 1), ("high", 2), ("low", 0), ("low", 1), ("low", 2)]


def test_tasks_run_concurrently(app):
    running = []
    peak = []
    lock = threading.Lock()

    @app.task
    def sleepy():
        with lock:
            running.append(1)
            peak.append(len(running))
        time.sleep(0.1)
        with lock:
            running.pop()

    results = [sleepy.delay() for _ in range(8)]
    drain(app, concurrency=4)

    assert all(r.status == "success" for r in results)
    assert max(peak) > 1


def test_backoff_stays_within_bounds(app):
    @app.task(retry_backoff=2, retry_backoff_max=10)
    def noop():
        pass

    for attempt in range(10):
        assert 0 <= noop.backoff(attempt) <= min(10, 2 * 2**attempt)


def test_get_times_out_for_unfinished_task(app):
    @app.task
    def never_run():
        pass

    with pytest.raises(TimeoutError):
        never_run.delay().get(timeout=0.1)
