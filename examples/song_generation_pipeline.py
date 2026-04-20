"""Real-world example: AI song generation pipeline.

Pattern:
  1. POST to provider (Suno-style) → get provider_job_id
  2. Poll provider every 20s until completed/failed (up to 8 attempts)
  3. Store track_url in our DB

This is exactly the shape of the polling worker in a live production AI SaaS.
The job queue handles retries for transient failures (provider 503 etc.) and
exponential backoff via the configured BACKOFF_SCHEDULE_SEC.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from jobs.queue import JobQueue
from jobs.worker import AsyncWorker

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("song-pipeline")

queue = JobQueue()
worker = AsyncWorker(queue=queue, concurrency=4)


@worker.on("submit_song_generation")
async def submit_song_generation(payload: dict[str, Any]) -> None:
    """Step 1: kick off generation, then enqueue a polling job."""
    order_id = int(payload["order_id"])
    prompt = payload["prompt"]
    log.info("Submitting song for order %d", order_id)

    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(
            "https://api.suno-fake.example/v1/generate",
            json={"prompt": prompt},
        )
        resp.raise_for_status()
        provider_job_id = resp.json()["job_id"]

    queue.enqueue(
        "poll_song_generation",
        {"order_id": order_id, "provider_job_id": provider_job_id, "polls_left": 8},
        idempotency_key=f"poll_{provider_job_id}",
    )
    log.info("Order %d → provider_job_id=%s, queued first poll", order_id, provider_job_id)


@worker.on("poll_song_generation")
async def poll_song_generation(payload: dict[str, Any]) -> None:
    """Step 2: poll provider for status. Re-enqueue self if still pending."""
    order_id = int(payload["order_id"])
    provider_job_id = payload["provider_job_id"]
    polls_left = int(payload.get("polls_left", 8))

    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            f"https://api.suno-fake.example/v1/jobs/{provider_job_id}",
        )
        resp.raise_for_status()
        data = resp.json()

    status = data["status"]
    if status == "completed":
        track_url = data["track_url"]
        log.info("Order %d completed, track_url=%s", order_id, track_url)
        # TODO: persist to your orders table here
        return
    if status == "failed":
        raise RuntimeError(f"provider failed: {data.get('error')}")
    if polls_left <= 0:
        raise RuntimeError(f"polling exhausted, last status={status}")

    from datetime import datetime, timedelta, timezone
    queue.enqueue(
        "poll_song_generation",
        {
            "order_id": order_id,
            "provider_job_id": provider_job_id,
            "polls_left": polls_left - 1,
        },
        scheduled_at=datetime.now(timezone.utc) + timedelta(seconds=20),
    )
    log.info("Order %d still %s, %d polls left, re-queued in 20s",
             order_id, status, polls_left - 1)


async def main() -> None:
    queue.create_schema()
    await worker.start()


if __name__ == "__main__":
    asyncio.run(main())
