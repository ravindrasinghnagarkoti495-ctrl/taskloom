# Design notes

Why taskloom is built the way it is, and what it gives up.

## 1. Leases instead of "pop and hope"

The simplest Redis queue is `LPUSH` to send and `BRPOP` to receive. The problem: once a
worker pops an id, Redis forgets about it. If the worker is killed before it finishes,
the task is gone.

taskloom moves the id from the ready list into an `inflight` sorted set whose score is a
**lease deadline** (`now + visibility_timeout`). Every worker periodically moves ids whose
deadline has passed back to the ready list. A crashed worker's tasks therefore come back
on their own, without any coordinator.

This is the same idea as SQS's visibility timeout.

**Trade-off:** a task can run twice if its worker is alive but slow to report. That is why
the guarantee is *at-least-once* and tasks should be idempotent.

## 2. Reserve has to be atomic

"Pop from the list" and "add to inflight" are two commands. If a worker dies between them,
the id is in neither place and is lost forever. The reserve step is a Lua script, which
Redis runs atomically:

```lua
local id = redis.call('RPOP', KEYS[1])
if not id then return false end
redis.call('ZADD', KEYS[2], ARGV[1], id)
return id
```

`BLMOVE` into a processing list would also be atomic, but a plain list does not record
*when* a task was taken. You would need a second structure for that, and the gap between
the two writes comes back. A sorted set holds both the id and its deadline.

Acks, retries and dead-lettering touch several keys too, but they don't need to read a
value before writing, so a `MULTI/EXEC` pipeline is enough.

## 3. Heartbeats

A fixed visibility timeout forces a bad choice. Make it short and long tasks are delivered
twice; make it long and a crashed worker's tasks sit idle for that long. Instead, the
timeout stays short (30s by default) and a heartbeat thread in each worker extends the
lease of every running task every `timeout / 3` seconds. Only a worker that has actually
stopped lets its leases run out.

## 4. Backoff with full jitter

Retry delays grow exponentially (`base * 2**attempt`, capped). The actual delay is a
random value between 0 and that ceiling ("full jitter", from the AWS Architecture Blog).
Without jitter, 1,000 tasks that failed together because a dependency went down would all
retry at the same moment and knock it over again.

Retries go through the `scheduled` sorted set, the same path as `countdown=` tasks, so
there is a single mechanism for "run this later".

## 5. Message bodies stored separately

Lists and sorted sets hold only ids; the JSON body is in `msg:<id>`. Moving a task between
states is then a cheap id move. Retries can update the body (attempt count, last error) in
one place, and a dead-lettered message keeps its full traceback for debugging.

The cost is one extra `GET` per task. Returning the body from the reserve script is on the
roadmap.

## 6. Threads, not asyncio, in the worker

Most real tasks are ordinary blocking functions (HTTP calls, database queries, sending
email). A thread pool runs them unchanged and still gives concurrency for I/O-bound work.
For CPU-bound tasks, run several worker processes; they coordinate only through Redis.
An asyncio worker for `async def` tasks is on the roadmap.

## 7. Priorities by queue order

A worker checks its queues in order on every fetch, so `-q critical,default` never runs a
`default` task while `critical` has work. This is strict priority: a busy high-priority queue
can starve the lower ones. Weighted fair scheduling is a possible future option.

## What this does not do (yet)

- Exactly-once execution: not achievable without the task's side effects being transactional.
- Redis Cluster: scripts touch keys that may hash to different slots. Hash tags in key
  names would fix this.
- Task time limits, periodic tasks, rate limits and workflows (chains/groups).
