# fastapi-async-job-queue

Lightweight Postgres-backed async job queue. **No Redis. No RabbitMQ. No Celery.** Just Postgres `SELECT ... FOR UPDATE SKIP LOCKED`.

I built this for an AI generation pipeline that polls a third-party API (Suno) for ~90 seconds per job. With Celery you'd need Redis + a separate worker process tree + flower for visibility. With this you need a `jobs` table.

## When to use this

- You already run Postgres
- Job throughput is < 1000/sec
- Jobs are long-running (5s to 5min) and need retry semantics
- You don't want to onboard another piece of infrastructure
- You want full visibility via plain SQL

## When NOT to use this

- > 10k jobs/sec → use a real broker
- Sub-second latency requirements → use Redis Streams or NATS JetStream
- You need pub/sub / fanout → use NATS or Kafka

## How `SKIP LOCKED` works

Multiple workers run this query in parallel:

```sql
SELECT id, payload FROM jobs
WHERE status = 'pending' AND scheduled_at <= now()
ORDER BY scheduled_at
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

Each worker grabs a different row and locks it. Other workers `SKIP` the locked row and get the next one. No worker ever sees the same job. No race conditions. Postgres handles the contention for free.

## Quickstart

```bash
git clone https://github.com/Ralphcode-collab/fastapi-async-job-queue
cd fastapi-async-job-queue
cp .env.example .env
docker compose up -d postgres
pip install -r requirements.txt

# Enqueue a few jobs
python -c "
import asyncio
from jobs.queue import JobQueue
async def main():
    q = JobQueue()
    q.create_schema()
    for i in range(5):
        q.enqueue('hello', {'who': f'user_{i}'})
asyncio.run(main())
"

# Run the example worker
python -m examples.song_generation_pipeline
```

## Features

- **At-least-once delivery** with idempotency keys (you supply `idempotency_key` on enqueue → duplicate enqueues no-op)
- **Exponential backoff retries** (default: 30s, 5min, 30min, 2h, then dead-letter)
- **Scheduled jobs** via `scheduled_at` column — schedule something for tomorrow with one INSERT
- **Visibility timeout** — if a worker dies mid-job, the job becomes available again after `visibility_sec`
- **Dead-letter queue**: jobs that exhaust retries land in `status='dead'` and are never re-attempted
- **Multi-handler dispatch**: register `handle_signup_email`, `handle_song_generation`, ... and the worker routes by `task_name`

## Project layout

```
jobs/
├── __init__.py
├── config.py
├── models.py        SQLAlchemy 2.x Job model + status enum
├── queue.py         enqueue / dequeue / mark_complete / fail_with_retry
└── worker.py        AsyncWorker loop with handler dispatch
examples/
└── song_generation_pipeline.py   Real-world Suno-style polling worker
tests/
└── test_backoff_logic.py         Pure backoff calculation, no DB
```

## Schema

```sql
CREATE TABLE jobs (
    id              BIGSERIAL PRIMARY KEY,
    task_name       TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    attempt         INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 5,
    scheduled_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    visible_until   TIMESTAMPTZ,
    last_error      TEXT,
    idempotency_key TEXT UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_jobs_pending_due
    ON jobs (scheduled_at)
    WHERE status = 'pending';
```

The partial index makes the dequeue query fast even with millions of completed jobs in the table.

## License

MIT.
