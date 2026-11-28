# Changelog

## 0.1.0 (unreleased)

- `@app.task` decorator with `.delay()` and `.apply_async(countdown=..., eta=..., queue=...)`
- Redis broker with atomic reserve (Lua) and lease-based at-least-once delivery
- Lease heartbeat for long-running tasks; expired leases are recovered automatically
- Retries with exponential backoff and full jitter, filtered by exception type
- Dead-letter queue per queue, with `requeue-dead`
- Result backend with `AsyncResult.get(timeout=...)`
- Multi-queue workers with strict priority order and a thread pool
- Graceful shutdown on SIGINT / SIGTERM
- CLI: `taskloom worker`, `taskloom stats`, `taskloom requeue-dead`
