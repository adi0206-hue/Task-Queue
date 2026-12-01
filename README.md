# Distributed Task Queue and Background Job Engine

An asynchronous job processing system built with Python, Redis, FastAPI and Docker.
The API accepts jobs (email triggers, data exports), Redis queues them, and a pool
of workers runs them with retries, a dead-letter queue and concurrency limits.

The queue engine is written from scratch on Redis primitives (no Celery or RQ).

## Architecture

```mermaid
flowchart LR
    C[Client] -->|REST| A[FastAPI]
    A -->|enqueue / inspect| R[(Redis)]
    W1[Worker 1] <-->|claim / ack / heartbeat| R
    W2[Worker N] <-->|claim / ack / heartbeat| R
    W1 --> M[SMTP server]
    W1 --> F[(Export volume)]
    A -->|download| F
```

### Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> scheduled: delay > 0
    [*] --> pending
    scheduled --> pending: due
    pending --> running: claimed
    running --> succeeded
    running --> retrying: failed, retries left
    retrying --> pending: backoff elapsed
    running --> dead: retries used up or permanent error
    running --> pending: worker shut down
    dead --> pending: manual retry
    pending --> cancelled
    scheduled --> cancelled
    retrying --> cancelled
```

## Quick start

You need Docker Desktop (or Docker Engine with Compose v2).

```bash
docker compose up --build -d
docker compose exec api python scripts/demo.py   # end-to-end walkthrough
```

| What | Where |
|---|---|
| Dashboard | http://localhost:8000 |
| Interactive API docs | http://localhost:8000/docs |
| Sent emails (Mailpit inbox) | http://localhost:8025 |
| Logs | `docker compose logs -f worker` |
| More workers | `docker compose up -d --scale worker=4` |
| Stop | `docker compose down` (add `-v` to erase data) |

If a port is taken, set `API_PORT` or `MAILPIT_PORT` in a `.env` file.

## Dashboard

Open http://localhost:8000. It's plain HTML, CSS and JavaScript in `app/static/`,
served by the API itself, so there is no build step and no extra container.

- **Overview:** one bar per queue showing scheduled, waiting, running and dead jobs, plus workers. Updates every 3 seconds.
- **Send a job:** pick a task, edit the payload and send it, or use the ready-made presets.
- **Jobs:** status, payload, result and errors for jobs you sent from this browser. Cancel, retry or download exports.
- **Dead letters:** read the error, retry or delete a job, or retry them all.

If `API_KEY` is set, the dashboard asks for it once per browser tab. The page itself is public; all data still goes through the protected API.

## API

```bash
# Send an email
curl -X POST localhost:8000/jobs -H 'Content-Type: application/json' -d '{
  "task": "send_email",
  "payload": {"to": "asha@example.com", "subject": "Hi", "body": "Hello"}
}'

# Export data (use "rows": [...] for your own data), run 10 seconds from now
curl -X POST localhost:8000/jobs -H 'Content-Type: application/json' -d '{
  "task": "export_data",
  "payload": {"format": "csv", "sample_rows": 1000},
  "delay_seconds": 10
}'

curl localhost:8000/jobs/<job_id>
curl -OJ localhost:8000/jobs/<job_id>/download
```

| Method and path | Purpose |
|---|---|
| `POST /jobs` | Submit a job |
| `GET /jobs/{id}` | State, attempts, result, last error |
| `DELETE /jobs/{id}` | Cancel a job that is not running |
| `GET /jobs/{id}/download` | Download a finished export |
| `GET /tasks` | Available tasks and payload schemas |
| `GET /queues` | Depth and totals per queue |
| `GET /workers` | Live workers (a crashed one drops off within 15s) |
| `GET /metrics` | Prometheus metrics |
| `GET /health` | Liveness, including Redis |
| `GET /queues/{queue}/dead` | List dead-lettered jobs |
| `POST /queues/{queue}/dead/retry` | Requeue up to 1000 of them |
| `POST /dead/{id}/retry` | Requeue one |
| `DELETE /dead/{id}` | Discard one |

Optional per-job settings: `delay_seconds`, `max_retries`, `timeout_seconds`,
`backoff_base_seconds`, `idempotency_key`.

## How reliability works

- **Atomic transitions.** Every state change is a Lua script, so two workers cannot
  claim the same job and a job is never left half-moved.
- **Leases and heartbeats.** A claimed job is leased for 30s and the worker renews it
  every 10s. If the worker dies, another worker recovers the job once the lease
  expires. Each lease has a token, so a stale worker cannot overwrite the new result.
- **Retries.** Exponential backoff with jitter: `base * 2^(attempt-1)`, capped, then
  scaled by a random 50-100%.
- **Dead-letter queue.** Jobs that exhaust retries, or raise `PermanentError`
  (for example an SMTP 5xx reply), are kept until you retry or delete them.
- **Concurrency control.** `WORKER_CONCURRENCY` limits jobs per worker process;
  `QUEUE_LIMITS` limits a queue across all workers.
- **Graceful shutdown.** On SIGTERM a worker stops claiming, waits up to 20s, then
  returns unfinished jobs to the queue without using up an attempt.

## Configuration

Compose passes these from your shell or a `.env` file:
`API_KEY`, `API_PORT`, `MAILPIT_PORT`, `WORKER_CONCURRENCY`, `QUEUE_LIMITS`,
`SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD`, `SMTP_STARTTLS`, `MAIL_FROM`.

The app also reads `REDIS_URL`, `WORKER_QUEUES`, `LEASE_SECONDS`, `POLL_INTERVAL`,
`SHUTDOWN_GRACE`, `RESULT_TTL` and `EXPORT_DIR` (see `app/config.py`). To change
these under Compose, add them to `docker-compose.yml`.

**Real email:** by default mail goes to Mailpit and never leaves your machine. To
send real mail, create `.env` (it is git-ignored; never commit it):

```
SMTP_HOST=smtp.your-provider.com
SMTP_PORT=587
SMTP_STARTTLS=true
SMTP_USER=your-user
SMTP_PASSWORD=your-password
MAIL_FROM=you@your-domain.com
```

**Authentication:** set `API_KEY` and send it as the `X-API-Key` header. `/health`
stays open. Ports are bound to `127.0.0.1` only.

## Adding a task

In `app/tasks.py`:

```python
class ResizePayload(Payload):
    image_id: str

@task("resize_image", ResizePayload, queue="default", max_retries=3)
async def resize_image(payload: ResizePayload, ctx: JobContext) -> dict:
    await asyncio.to_thread(do_resize, payload.image_id)  # your blocking code
    return {"done": True}
```

A new queue name must also be added to `WORKER_QUEUES`. Rebuild with
`docker compose up --build -d`.

## Tests

The tests run against a real Redis server.

```bash
docker compose --profile test run --rm --build tests
```

Without Docker (Redis on localhost, Python 3.11+):

```bash
pip install -r requirements-dev.txt
pytest
```

## Project layout

```
app/
  api.py        REST endpoints, serves the dashboard
  static/       dashboard (index.html, style.css, app.js)
  broker.py     queue operations
  scripts.py    Lua scripts (atomic state transitions)
  worker.py     worker pool, heartbeats, shutdown, maintenance
  tasks.py      email, export and demo tasks
  registry.py   @task decorator
  config.py     environment settings
scripts/demo.py end-to-end walkthrough
tests/          broker, worker and API tests
```

## Design limits

- **At-least-once delivery.** A job can run twice if a worker dies after doing the work
  but before acknowledging it. Handlers should be idempotent; an email may repeat.
- **One Redis instance.** No Redis Cluster or automatic failover. With the default
  append-only file settings, a Redis crash can lose about the last second of writes.
- **Handlers must not block the event loop.** Use `asyncio.to_thread`. A thread cannot
  be force-stopped, so it may keep running after its job times out.
- **Polling.** Idle workers check for work every 0.2s.
- After a crash, the lost job counts against its queue limit until the lease expires.
- Finished jobs (and idempotency keys) expire after 24 hours. Export files are not
  cleaned up automatically.
- No priorities or recurring (cron) schedules.
