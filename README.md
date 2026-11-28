# taskloom

[![CI](https://github.com/ravindrasinghnagarkoti495-ctrl/taskloom/actions/workflows/ci.yml/badge.svg)](https://github.com/ravindrasinghnagarkoti495-ctrl/taskloom/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

A small task queue for Python on top of Redis. Think of it as a mini Celery.

## Why I built this

I use Celery at work pretty much every day. Retries, delayed tasks, workers dying in the
middle of a job: I'd seen all of it, but only from the outside. At some point I wanted to
know what actually happens inside Redis when you call `.delay()`, and what stops a task
from disappearing when a worker gets killed.

So I wrote one. It's around 750 lines, which is small enough to read in one sitting.

## Quick look

```python
from taskloom import Taskloom

app = Taskloom("redis://localhost:6379/0")

@app.task(max_retries=5, retry_for=(ConnectionError,))
def send_welcome_email(user_id):
    ...

result = send_welcome_email.delay(42)
print(result.get(timeout=10))
```

Start a worker:

```bash
taskloom worker myproject.tasks:app -q critical,default -c 8
```

## What it does

- if a worker crashes mid-task, the task isn't lost. Another worker picks it up
- retries with exponential backoff (plus jitter), only for the exceptions you choose
- tasks that keep failing go to a dead-letter queue, and you can push them back later
- delayed tasks with `countdown=` / `eta=`
- queue priority: `-q critical,default` always empties `critical` first
- results with `result.get(timeout=...)`
- Ctrl+C lets running tasks finish before the worker exits

## How it works

The part I spent the most time on was making sure a task never gets lost.

A plain Redis queue is just `LPUSH` + `BRPOP`. The problem is that once a worker pops a
task, Redis forgets about it. If the worker dies right after that, the task is gone.

What I did instead:

1. When a worker takes a task, the id moves from the queue into an `inflight` sorted set.
   The score is a deadline (now + 30s). I think of it as a lease.
2. The pop and the move run in a single **Lua script**, so nothing can happen in between.
   If these were two separate commands, a crash between them would lose the task.
3. While the task is running, a heartbeat thread keeps pushing the deadline forward.
4. Workers keep checking for expired deadlines and put those tasks back in the queue. So if
   a worker dies, its tasks come back on their own.

```mermaid
flowchart LR
    P[task.delay] --> Q[(queue)]
    P -->|countdown| S[(scheduled)]
    S -->|when due| Q
    Q -->|Lua: pop + lease| I[(inflight)]
    I --> W[worker]
    W -->|ok| R[(result)]
    W -->|failed, retry| S
    W -->|failed, no retries left| D[(dead letter)]
    I -->|lease expired| Q
```

One catch: this means a task can sometimes run **twice**, for example if a worker freezes
for longer than the lease and someone else picks the task up. So tasks should be
idempotent. Celery with `acks_late` and SQS work the same way. More notes on the
trade-offs are in [DESIGN.md](DESIGN.md).

## Try it

```bash
pip install -e .
docker compose up -d              # redis + 2 workers
python -m examples.producer       # sends a few tasks
taskloom stats examples.tasks:app
```

You should see something like:

```
add(2, 3)            -> 5
charge_payment       -> {'order_id': 'ORD-1001', 'amount': 499, 'status': 'captured'}
send_welcome_email   -> {'user_id': 42, 'sent': True}
add in 3s            -> 30
flaky_report         -> dead-lettered: RuntimeError: report service is down
```

## Usage

```python
@app.task(
    queue="emails",
    max_retries=5,
    retry_backoff=2,          # seconds, doubles every retry
    retry_backoff_max=300,
    retry_for=(ConnectionError,),
)
def send_email(to, subject):
    ...

send_email.delay("a@b.com", "hi")
send_email.apply_async(("a@b.com", "hi"), countdown=30)
send_email.apply_async(("a@b.com", "hi"), queue="critical")
```

Args and return values need to be JSON-serialisable.

CLI:

```bash
taskloom worker app.tasks:app -q critical,default -c 8
taskloom worker app.tasks:app --burst        # exit when the queue is empty
taskloom stats app.tasks:app
taskloom requeue-dead app.tasks:app -q emails
```

Redis URL comes from `TASKLOOM_REDIS_URL` (default `redis://localhost:6379/0`).

## Running tests

```bash
pip install -e ".[dev]"
pytest                                                    # uses fakeredis
TASKLOOM_TEST_REDIS_URL=redis://localhost:6379/0 pytest   # real redis
```

## What's next

- [ ] it's slower than I'd like right now. Each task takes 2 Redis round trips, I want to bring that down to 1
- [ ] batch enqueue
- [ ] Prometheus metrics + a small dashboard
- [ ] time limits per task
- [ ] cron / periodic tasks
- [ ] benchmark against Celery and RQ
- [ ] publish on PyPI

Issues and suggestions are welcome.
