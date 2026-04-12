"""Queue API: enqueue, dequeue, mark_complete, fail_with_retry.

Pure synchronous SQLAlchemy. Wrap calls in `asyncio.to_thread` from async
contexts — see `jobs/worker.py` for the pattern.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from .config import settings
from .models import Base, Job, engine

log = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def calculate_next_retry_at(attempt: int, *, schedule: list[int] | None = None) -> datetime:
    """Pick the next backoff delay from the schedule. Last entry repeats."""
    sched = schedule or settings.backoff_schedule
    if not sched:
        return _utc_now() + timedelta(seconds=60)
    idx = min(attempt, len(sched) - 1)
    return _utc_now() + timedelta(seconds=sched[idx])


class JobQueue:
    def create_schema(self) -> None:
        Base.metadata.create_all(engine)

    def enqueue(
        self,
        task_name: str,
        payload: dict[str, Any],
        *,
        scheduled_at: datetime | None = None,
        max_attempts: int = 5,
        idempotency_key: str | None = None,
    ) -> int | None:
        """Insert a job. If idempotency_key collides, returns None."""
        stmt = pg_insert(Job).values(
            task_name=task_name,
            payload=payload,
            scheduled_at=scheduled_at or _utc_now(),
            max_attempts=max_attempts,
            idempotency_key=idempotency_key,
        ).returning(Job.id)
        if idempotency_key is not None:
            stmt = stmt.on_conflict_do_nothing(index_elements=["idempotency_key"])

        with Session(engine) as s:
            row = s.execute(stmt).scalar_one_or_none()
            s.commit()
            return row

    def dequeue(self, *, visibility_sec: int | None = None) -> Job | None:
        """Atomically claim one pending job. Returns None if none available.

        Uses SKIP LOCKED so concurrent workers never collide on the same row.
        """
        vis = visibility_sec or settings.visibility_timeout_sec
        sql = text(
            """
            UPDATE jobs
               SET status = 'in_progress',
                   attempt = attempt + 1,
                   visible_until = now() + (:vis * interval '1 second'),
                   updated_at = now()
             WHERE id = (
                SELECT id FROM jobs
                 WHERE (
                    status = 'pending'
                    OR (status = 'in_progress' AND visible_until < now())
                 )
                   AND scheduled_at <= now()
                 ORDER BY scheduled_at, id
                 FOR UPDATE SKIP LOCKED
                 LIMIT 1
             )
             RETURNING id, task_name, payload, status, attempt, max_attempts,
                       scheduled_at, visible_until, last_error, idempotency_key,
                       created_at, updated_at
            """
        )
        with Session(engine) as s:
            row = s.execute(sql, {"vis": vis}).mappings().fetchone()
            s.commit()
            if row is None:
                return None
            job = Job()
            for k, v in dict(row).items():
                setattr(job, k, v)
            return job

    def mark_complete(self, job_id: int) -> None:
        with Session(engine) as s:
            s.execute(
                text("UPDATE jobs SET status='done', updated_at=now() WHERE id=:id"),
                {"id": job_id},
            )
            s.commit()

    def fail_with_retry(self, job: Job, error: str) -> str:
        """Decide between retry and dead-letter. Returns final status."""
        if job.attempt >= job.max_attempts:
            with Session(engine) as s:
                s.execute(
                    text(
                        "UPDATE jobs SET status='dead', last_error=:err, "
                        "updated_at=now() WHERE id=:id"
                    ),
                    {"id": job.id, "err": error[:2000]},
                )
                s.commit()
                log.error("Job %d (task=%s) reached max_attempts, dead-lettered",
                          job.id, job.task_name)
            return "dead"

        next_at = calculate_next_retry_at(job.attempt)
        with Session(engine) as s:
            s.execute(
                text(
                    "UPDATE jobs SET status='pending', scheduled_at=:sched, "
                    "last_error=:err, visible_until=NULL, updated_at=now() "
                    "WHERE id=:id"
                ),
                {"id": job.id, "sched": next_at, "err": error[:2000]},
            )
            s.commit()
        log.info("Job %d (task=%s) failed, retry %d/%d at %s",
                 job.id, job.task_name, job.attempt, job.max_attempts, next_at.isoformat())
        return "pending"

    def stats(self) -> dict[str, int]:
        with Session(engine) as s:
            rows = s.execute(
                text("SELECT status, COUNT(*) FROM jobs GROUP BY status")
            ).fetchall()
            return {status: count for status, count in rows}
