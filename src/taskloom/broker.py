"""Redis storage layout and the atomic operations the queue is built on.

Keys (``{p}`` is the prefix, ``{q}`` a queue name)::

    {p}:queues            SET   every queue name ever used (for stats)
    {p}:queue:{q}         LIST  ids ready to run (LPUSH in, RPOP out -> FIFO)
    {p}:inflight:{q}      ZSET  ids being processed, scored by lease deadline
    {p}:scheduled:{q}     ZSET  ids waiting for a countdown / retry, scored by run-at time
    {p}:dead:{q}          LIST  ids that exhausted their retries
    {p}:msg:{id}          STR   message body (JSON)
    {p}:result:{id}       STR   outcome (JSON), expires after ``result_ttl``

A worker takes a *lease* on a message: the id moves from the ready list into the
inflight set with a deadline. While the task runs the worker keeps pushing the
deadline forward. If the worker dies, the deadline passes and any worker moves
the id back to the ready list. That gives at-least-once delivery.
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, Optional

import redis

from .message import Message

# Pop the oldest ready id and lease it in one step, so a crash between the two
# can never lose a message.
_RESERVE = """
local id = redis.call('RPOP', KEYS[1])
if not id then
  return false
end
redis.call('ZADD', KEYS[2], ARGV[1], id)
return id
"""

# Move every id in a sorted set whose score is <= now back to a ready list.
# Used both to release due scheduled tasks and to recover expired leases.
_PROMOTE = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, id in ipairs(due) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('LPUSH', KEYS[2], id)
end
return #due
"""


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class Broker:
    def __init__(
        self,
        client: redis.Redis,
        prefix: str = "taskloom",
        visibility_timeout: float = 30.0,
        result_ttl: int = 86400,
    ) -> None:
        self.redis: Any = client  # redis-py stubs mix sync and async return types
        self.prefix = prefix
        self.visibility_timeout = visibility_timeout
        self.result_ttl = result_ttl
        self._reserve = client.register_script(_RESERVE)
        self._promote = client.register_script(_PROMOTE)

    # -- keys ---------------------------------------------------------------

    def _key(self, *parts: str) -> str:
        return ":".join((self.prefix, *parts))

    def queue_key(self, queue: str) -> str:
        return self._key("queue", queue)

    def inflight_key(self, queue: str) -> str:
        return self._key("inflight", queue)

    def scheduled_key(self, queue: str) -> str:
        return self._key("scheduled", queue)

    def dead_key(self, queue: str) -> str:
        return self._key("dead", queue)

    def message_key(self, task_id: str) -> str:
        return self._key("msg", task_id)

    def result_key(self, task_id: str) -> str:
        return self._key("result", task_id)

    # -- producer side ------------------------------------------------------

    def enqueue(self, msg: Message, eta: Optional[float] = None) -> None:
        with self.redis.pipeline() as pipe:
            pipe.set(self.message_key(msg.id), msg.to_json())
            pipe.sadd(self._key("queues"), msg.queue)
            if eta is not None and eta > time.time():
                pipe.zadd(self.scheduled_key(msg.queue), {msg.id: eta})
            else:
                pipe.lpush(self.queue_key(msg.queue), msg.id)
            pipe.execute()

    # -- worker side --------------------------------------------------------

    def reserve(self, queue: str) -> Optional[Message]:
        deadline = time.time() + self.visibility_timeout
        raw_id = self._reserve(keys=[self.queue_key(queue), self.inflight_key(queue)], args=[deadline])
        if raw_id is None:
            return None
        task_id = _text(raw_id)
        body = self.redis.get(self.message_key(task_id))
        if body is None:
            # The body is gone (deleted by hand or expired), so there is nothing to run.
            self.redis.zrem(self.inflight_key(queue), task_id)
            return None
        return Message.from_json(body)

    def extend(self, msg: Message) -> None:
        deadline = time.time() + self.visibility_timeout
        self.redis.zadd(self.inflight_key(msg.queue), {msg.id: deadline}, xx=True)

    def ack(self, msg: Message, result: Any) -> None:
        # Serialise first so a non-JSON result raises before anything is written.
        outcome = json.dumps({"status": "success", "result": result, "finished_at": time.time()})
        with self.redis.pipeline() as pipe:
            pipe.zrem(self.inflight_key(msg.queue), msg.id)
            pipe.delete(self.message_key(msg.id))
            pipe.set(self.result_key(msg.id), outcome, ex=self.result_ttl)
            pipe.execute()

    def retry(self, msg: Message, delay: float, error: str) -> None:
        msg.attempts += 1
        msg.last_error = error
        with self.redis.pipeline() as pipe:
            pipe.zrem(self.inflight_key(msg.queue), msg.id)
            pipe.set(self.message_key(msg.id), msg.to_json())
            pipe.zadd(self.scheduled_key(msg.queue), {msg.id: time.time() + delay})
            pipe.execute()

    def bury(self, msg: Message, error: str, details: Optional[str] = None) -> None:
        """Dead-letter a message.

        ``error`` is the short reason stored in the result; ``details`` (e.g. a
        traceback) is kept on the message for debugging.
        """
        msg.last_error = details or error
        outcome = json.dumps({"status": "failed", "error": error, "finished_at": time.time()})
        with self.redis.pipeline() as pipe:
            pipe.zrem(self.inflight_key(msg.queue), msg.id)
            pipe.set(self.message_key(msg.id), msg.to_json())
            pipe.lpush(self.dead_key(msg.queue), msg.id)
            pipe.set(self.result_key(msg.id), outcome, ex=self.result_ttl)
            pipe.execute()

    def promote_due(self, queue: str, limit: int = 500) -> int:
        keys = [self.scheduled_key(queue), self.queue_key(queue)]
        return int(self._promote(keys=keys, args=[time.time(), limit]))

    def requeue_expired(self, queue: str, limit: int = 500) -> int:
        keys = [self.inflight_key(queue), self.queue_key(queue)]
        return int(self._promote(keys=keys, args=[time.time(), limit]))

    # -- inspection & admin -------------------------------------------------

    def get_result(self, task_id: str) -> Optional[Dict[str, Any]]:
        raw = self.redis.get(self.result_key(task_id))
        return json.loads(raw) if raw is not None else None

    def requeue_dead(self, queue: str) -> int:
        moved = 0
        while True:
            raw_id = self.redis.rpop(self.dead_key(queue))
            if raw_id is None:
                return moved
            task_id = _text(raw_id)
            body = self.redis.get(self.message_key(task_id))
            if body is None:
                continue
            msg = Message.from_json(body)
            msg.attempts = 0
            with self.redis.pipeline() as pipe:
                pipe.set(self.message_key(task_id), msg.to_json())
                pipe.delete(self.result_key(task_id))
                pipe.lpush(self.queue_key(queue), task_id)
                pipe.execute()
            moved += 1

    def queue_names(self) -> list:
        return sorted(_text(q) for q in self.redis.smembers(self._key("queues")))

    def stats(self) -> Dict[str, Dict[str, int]]:
        out = {}
        for queue in self.queue_names():
            out[queue] = {
                "ready": int(self.redis.llen(self.queue_key(queue))),
                "inflight": int(self.redis.zcard(self.inflight_key(queue))),
                "scheduled": int(self.redis.zcard(self.scheduled_key(queue))),
                "dead": int(self.redis.llen(self.dead_key(queue))),
            }
        return out
