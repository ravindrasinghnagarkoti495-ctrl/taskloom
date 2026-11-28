import os

import fakeredis
import pytest
import redis

from taskloom import Taskloom


@pytest.fixture
def client():
    """In-memory Redis by default; set TASKLOOM_TEST_REDIS_URL to test against a real server."""
    url = os.environ.get("TASKLOOM_TEST_REDIS_URL")
    conn = redis.Redis.from_url(url) if url else fakeredis.FakeRedis()
    conn.flushdb()
    yield conn
    conn.flushdb()


@pytest.fixture
def app(client):
    return Taskloom(client=client, visibility_timeout=5)


def drain(app, queues=None, concurrency=2):
    """Run a worker until there is nothing left to do."""
    worker = app.worker(queues=queues, concurrency=concurrency, maintenance_interval=0)
    worker.run(burst=True)
    return worker
