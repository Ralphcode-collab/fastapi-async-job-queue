"""Async worker loop with handler dispatch.

Register handlers with @worker.on('task_name') and run worker.start().
Handlers are async functions that receive the payload dict.
"""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Awaitable, Callable

from .config import settings
from .models import Job
from .queue import JobQueue

log = logging.getLogger(__name__)

HandlerT = Callable[[dict], Awaitable[None]]


class AsyncWorker:
    def __init__(
        self,
        *,
        queue: JobQueue | None = None,
        poll_interval_sec: float | None = None,
        concurrency: int = 1,
    ) -> None:
        self._queue = queue or JobQueue()
        self._poll_interval = poll_interval_sec or settings.worker_poll_interval_sec
        self._concurrency = max(1, concurrency)
        self._handlers: dict[str, HandlerT] = {}
        self._stop = asyncio.Event()

    def on(self, task_name: str) -> Callable[[HandlerT], HandlerT]:
        def decorator(fn: HandlerT) -> HandlerT:
            if task_name in self._handlers:
                raise ValueError(f"handler for {task_name!r} already registered")
            self._handlers[task_name] = fn
            return fn
        return decorator

    async def _process_one(self) -> bool:
        """Returns True if a job was processed, False if queue was empty."""
        job: Job | None = await asyncio.to_thread(self._queue.dequeue)
        if job is None:
            return False

        handler = self._handlers.get(job.task_name)
        if handler is None:
            await asyncio.to_thread(
                self._queue.fail_with_retry,
                job,
                f"no handler registered for task {job.task_name!r}",
            )
            return True

        try:
            await handler(dict(job.payload))
        except Exception as exc:
            log.exception("Handler for %s (job %d) raised", job.task_name, job.id)
            await asyncio.to_thread(self._queue.fail_with_retry, job, repr(exc))
            return True

        await asyncio.to_thread(self._queue.mark_complete, job.id)
        return True

    async def _worker_loop(self, name: str) -> None:
        log.info("Worker %s started", name)
        while not self._stop.is_set():
            try:
                processed = await self._process_one()
            except Exception:
                log.exception("Worker %s loop iteration crashed", name)
                processed = False
            if not processed:
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    pass
        log.info("Worker %s stopped", name)

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop.set)
            except NotImplementedError:
                pass

        if not self._handlers:
            raise RuntimeError("no handlers registered — call @worker.on('task') first")

        log.info("Starting %d workers, handlers: %s",
                 self._concurrency, sorted(self._handlers))
        await asyncio.gather(*[
            self._worker_loop(f"w{i}") for i in range(self._concurrency)
        ])
