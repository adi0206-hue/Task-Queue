"""Worker process: a pool of async slots that claim and execute jobs.

Run with:  python -m app.worker
"""

import asyncio
import contextlib
import json
import logging
import os
import signal
import socket
import time
import uuid
from typing import Any

from pydantic import ValidationError
from redis.exceptions import RedisError

import app.tasks  # noqa: F401  (importing registers the tasks)
from app.broker import Broker
from app.config import Settings
from app.registry import TASKS, JobContext, PermanentError

log = logging.getLogger("worker")


class Worker:
    def __init__(self, broker: Broker, worker_id: str | None = None) -> None:
        self.broker = broker
        self.settings = broker.settings
        self.id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.active = 0
        self._stopping = asyncio.Event()
        self._started_at = int(time.time())

    def stop(self) -> None:
        """Stop claiming new jobs; run() returns once in-flight jobs are dealt with."""
        self._stopping.set()

    async def run(self) -> None:
        log.info(
            "worker %s started: queues=%s concurrency=%d",
            self.id,
            ",".join(self.settings.worker_queues),
            self.settings.worker_concurrency,
        )
        background = [
            asyncio.create_task(self._maintenance()),
            asyncio.create_task(self._presence()),
        ]
        slots = [
            asyncio.create_task(self._slot(n)) for n in range(self.settings.worker_concurrency)
        ]
        try:
            await self._stopping.wait()
            log.info("shutting down: waiting for %d running job(s)", self.active)
            await asyncio.wait(slots, timeout=self.settings.shutdown_grace)
        finally:
            # Slots still busy are cancelled, which hands their jobs back to the queue.
            for item in (*slots, *background):
                item.cancel()
            await asyncio.gather(*slots, *background, return_exceptions=True)
            with contextlib.suppress(RedisError):
                await self.broker.unregister_worker(self.id)
            log.info("worker %s stopped", self.id)

    async def _pause(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), seconds)

    async def _slot(self, number: int) -> None:
        queues = self.settings.worker_queues
        turn = number
        while not self._stopping.is_set():
            try:
                claimed = None
                # Rotate the starting queue so a busy queue cannot starve the others.
                for offset in range(len(queues)):
                    claimed = await self.broker.claim(queues[(turn + offset) % len(queues)], self.id)
                    if claimed:
                        break
                turn += 1
                if claimed:
                    await self._execute(*claimed)
                else:
                    await self._pause(self.settings.poll_interval)
            except RedisError as exc:
                log.error("redis error: %s", exc)
                await self._pause(1)
            except Exception:
                log.exception("unexpected error in worker slot")
                await self._pause(1)

    async def _invoke(self, job: dict[str, Any]) -> Any:
        spec = TASKS.get(job["task"])
        if spec is None:
            raise PermanentError(f"unknown task {job['task']!r}")
        try:
            payload = spec.payload_model.model_validate(job["payload"])
        except ValidationError as exc:
            raise PermanentError(f"invalid payload: {exc}") from exc
        context = JobContext(job["id"], job["attempts"], self.settings)
        result = await spec.handler(payload, context)
        json.dumps(result)  # an unserialisable result counts as a failed attempt
        return result

    async def _keep_lease(
        self, job: dict[str, Any], token: str, running: asyncio.Task, lost: asyncio.Event
    ) -> None:
        while True:
            await asyncio.sleep(self.settings.lease_seconds / 3)
            try:
                owned = await self.broker.heartbeat(job, token)
            except RedisError as exc:
                log.warning("heartbeat failed for %s: %s", job["id"], exc)
                continue
            if not owned:
                lost.set()
                running.cancel()
                return

    async def _execute(self, job: dict[str, Any], token: str) -> None:
        label = f"{job['task']} {job['id']} (attempt {job['attempts']})"
        log.info("started %s", label)
        self.active += 1
        lease_lost = asyncio.Event()
        running = asyncio.create_task(self._invoke(job))
        heartbeat = asyncio.create_task(self._keep_lease(job, token, running, lease_lost))
        try:
            done, _ = await asyncio.wait({running}, timeout=job["timeout_seconds"])
            if not done:
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)
                await self._record_failure(
                    job, token, f"Timeout: exceeded {job['timeout_seconds']:g}s", label
                )
            elif lease_lost.is_set() and running.cancelled():
                log.warning("lease lost, abandoned %s", label)
            elif running.cancelled():
                await self._record_failure(job, token, "Cancelled: the task cancelled itself", label)
            elif (error := running.exception()) is not None:
                await self._record_failure(
                    job,
                    token,
                    f"{type(error).__name__}: {error}",
                    label,
                    permanent=isinstance(error, PermanentError),
                )
            elif await self.broker.complete(job, token, running.result()):
                log.info("succeeded %s", label)
            else:
                log.warning("result discarded, lease no longer held: %s", label)
        except asyncio.CancelledError:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
            with contextlib.suppress(RedisError):
                if await self.broker.release(job, token):
                    log.info("returned to queue: %s", label)
            raise
        finally:
            heartbeat.cancel()
            self.active -= 1

    async def _record_failure(
        self,
        job: dict[str, Any],
        token: str,
        error: str,
        label: str,
        *,
        permanent: bool = False,
    ) -> None:
        outcome = await self.broker.fail(job, token, error, permanent=permanent)
        log.warning("failed %s -> %s: %s", label, outcome or "ignored", error)

    async def _maintenance(self) -> None:
        """Promote due jobs and recover abandoned ones.

        Every worker does this. The scripts are atomic, so overlap is harmless
        and there is no separate scheduler to become a single point of failure.
        """
        last_reap = 0.0
        while True:
            try:
                reap = time.monotonic() - last_reap >= min(1.0, self.settings.lease_seconds / 3)
                for queue in await self.broker.queue_names():
                    await self.broker.promote_due(queue)
                    if reap and (count := await self.broker.reap_expired(queue)):
                        log.warning("recovered %d abandoned job(s) on %s", count, queue)
                if reap:
                    last_reap = time.monotonic()
            except RedisError as exc:
                log.error("maintenance error: %s", exc)
            await asyncio.sleep(self.settings.poll_interval)

    async def _presence(self) -> None:
        while True:
            try:
                await self.broker.register_worker(
                    self.id,
                    {
                        "queues": ",".join(self.settings.worker_queues),
                        "concurrency": self.settings.worker_concurrency,
                        "active": self.active,
                        "started_at": self._started_at,
                        "last_seen": int(time.time()),
                    },
                )
            except RedisError as exc:
                log.error("could not report worker status: %s", exc)
            await asyncio.sleep(2)


async def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    broker = Broker(Settings.from_env())
    worker = Worker(broker)
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        # Not available on Windows; there Ctrl+C stops the worker and leases recover jobs.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(signum, worker.stop)
    try:
        await worker.run()
    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(main())
