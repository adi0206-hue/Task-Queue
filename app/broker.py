"""The queue engine: all reads and writes to Redis go through Broker.

Keys (with the default "tq" prefix):
    tq:job:<id>               hash    job data and state
    tq:q:<queue>:ready        list    waiting to be claimed (FIFO)
    tq:q:<queue>:delayed      zset    scheduled or awaiting retry, scored by run time
    tq:q:<queue>:processing   zset    claimed, scored by lease deadline
    tq:q:<queue>:dead         zset    dead-letter queue, scored by time of death
    tq:q:<queue>:stats        hash    lifetime counters
    tq:queues                 set     every queue that has received a job
    tq:idem:<task>:<key>      string  idempotency key -> job id
    tq:worker:<id>            hash    live worker info (expires)
"""

import json
import random
import uuid
from typing import Any

from redis.asyncio import BlockingConnectionPool, Redis

from app import scripts
from app.config import Settings

INT_FIELDS = ("attempts", "max_retries", "created_at", "started_at", "finished_at", "run_at")
FLOAT_FIELDS = ("timeout_seconds", "backoff_base_seconds", "backoff_max_seconds")
COUNTERS = ("enqueued", "succeeded", "failed_attempts", "retried", "dead_lettered")


def backoff_seconds(attempt: int, base: float, maximum: float) -> float:
    """Exponential backoff with jitter: base, 2x, 4x ... capped, then scaled 50-100%.

    The jitter stops many failed jobs from retrying at the same instant.
    """
    ceiling = min(maximum, base * 2 ** min(max(attempt - 1, 0), 30))
    return ceiling * random.uniform(0.5, 1.0)


def _decode(raw: dict[str, str]) -> dict[str, Any]:
    job: dict[str, Any] = dict(raw)
    job.pop("token", None)
    for name in INT_FIELDS:
        if name in job:
            job[name] = int(job[name])
    for name in FLOAT_FIELDS:
        if name in job:
            job[name] = float(job[name])
    for name in ("payload", "result"):
        if name in job:
            job[name] = json.loads(job[name])
    return job


class Broker:
    def __init__(self, settings: Settings, redis: Redis | None = None) -> None:
        self.settings = settings
        # A blocking pool makes bursts wait for a free connection instead of failing.
        self.redis = redis or Redis.from_pool(
            BlockingConnectionPool.from_url(
                settings.redis_url,
                max_connections=50,
                timeout=10,
                decode_responses=True,
                socket_timeout=10,
                socket_connect_timeout=5,
            )
        )
        register = self.redis.register_script
        self._enqueue = register(scripts.ENQUEUE)
        self._claim = register(scripts.CLAIM)
        self._heartbeat = register(scripts.HEARTBEAT)
        self._complete = register(scripts.COMPLETE)
        self._fail = register(scripts.FAIL)
        self._promote = register(scripts.PROMOTE)
        self._release = register(scripts.RELEASE)
        self._retry_dead = register(scripts.RETRY_DEAD)
        self._delete_dead = register(scripts.DELETE_DEAD)
        self._cancel = register(scripts.CANCEL)

    async def close(self) -> None:
        await self.redis.aclose()

    # ---- keys ------------------------------------------------------------

    def _key(self, *parts: str) -> str:
        return ":".join((self.settings.key_prefix, *parts))

    def _job(self, job_id: str) -> str:
        return self._key("job", job_id)

    def _q(self, queue: str, part: str) -> str:
        return self._key("q", queue, part)

    # ---- producing -------------------------------------------------------

    async def enqueue(
        self,
        task: str,
        payload: dict[str, Any],
        *,
        queue: str = "default",
        max_retries: int = 3,
        timeout_seconds: float = 30,
        backoff_base_seconds: float = 2,
        backoff_max_seconds: float = 300,
        delay_seconds: float = 0,
        idempotency_key: str | None = None,
    ) -> tuple[str, bool]:
        """Add a job. Returns (job_id, created); created is False for a duplicate."""
        job_id = uuid.uuid4().hex
        fields = {
            "id": job_id,
            "task": task,
            "queue": queue,
            "payload": json.dumps(payload),
            "attempts": 0,
            "max_retries": max_retries,
            "timeout_seconds": timeout_seconds,
            "backoff_base_seconds": backoff_base_seconds,
            "backoff_max_seconds": backoff_max_seconds,
        }
        keys = [
            self._job(job_id),
            self._q(queue, "ready"),
            self._q(queue, "delayed"),
            self._q(queue, "stats"),
            self._key("queues"),
        ]
        if idempotency_key:
            keys.append(self._key("idem", task, idempotency_key))
        args: list[Any] = [
            job_id,
            queue,
            int(delay_seconds * 1000),
            self.settings.result_ttl,
            self._job(""),
        ]
        for name, value in fields.items():
            args += [name, value]
        stored_id, created = await self._enqueue(keys=keys, args=args)
        return stored_id, bool(created)

    # ---- consuming -------------------------------------------------------

    async def claim(self, queue: str, worker_id: str) -> tuple[dict[str, Any], str] | None:
        """Take the next job and lease it. Returns (job, lease_token) or None."""
        token = uuid.uuid4().hex
        flat = await self._claim(
            keys=[self._q(queue, "ready"), self._q(queue, "processing")],
            args=[
                self._job(""),
                int(self.settings.lease_seconds * 1000),
                self.settings.queue_limits.get(queue, 0),
                token,
                worker_id,
            ],
        )
        if not flat:
            return None
        return _decode(dict(zip(flat[::2], flat[1::2]))), token

    async def heartbeat(self, job: dict[str, Any], token: str) -> bool:
        return bool(
            await self._heartbeat(
                keys=[self._job(job["id"]), self._q(job["queue"], "processing")],
                args=[job["id"], token, int(self.settings.lease_seconds * 1000)],
            )
        )

    async def complete(self, job: dict[str, Any], token: str, result: Any) -> bool:
        queue = job["queue"]
        return bool(
            await self._complete(
                keys=[self._job(job["id"]), self._q(queue, "processing"), self._q(queue, "stats")],
                args=[job["id"], token, json.dumps(result), self.settings.result_ttl],
            )
        )

    async def fail(
        self,
        job: dict[str, Any],
        token: str,
        error: str,
        *,
        permanent: bool = False,
        only_if_expired: bool = False,
    ) -> str | None:
        """Record a failed attempt. Returns "retrying", "dead", or None if not owned."""
        queue = job["queue"]
        delay = backoff_seconds(
            job["attempts"], job["backoff_base_seconds"], job["backoff_max_seconds"]
        )
        outcome = await self._fail(
            keys=[
                self._job(job["id"]),
                self._q(queue, "processing"),
                self._q(queue, "delayed"),
                self._q(queue, "dead"),
                self._q(queue, "stats"),
            ],
            args=[job["id"], token, error[:2000], int(delay * 1000), int(permanent), int(only_if_expired)],
        )
        return outcome or None

    async def release(self, job: dict[str, Any], token: str) -> bool:
        queue = job["queue"]
        return bool(
            await self._release(
                keys=[self._job(job["id"]), self._q(queue, "processing"), self._q(queue, "ready")],
                args=[job["id"], token],
            )
        )

    # ---- maintenance -----------------------------------------------------

    async def promote_due(self, queue: str, batch: int = 100) -> int:
        """Move delayed jobs whose time has come onto the ready list."""
        return await self._promote(
            keys=[self._q(queue, "delayed"), self._q(queue, "ready")],
            args=[self._job(""), batch],
        )

    async def reap_expired(self, queue: str) -> int:
        """Recover jobs whose worker stopped renewing the lease (crash or hang)."""
        seconds, micros = await self.redis.time()
        now_ms = seconds * 1000 + micros // 1000
        processing = self._q(queue, "processing")
        expired = await self.redis.zrangebyscore(processing, "-inf", now_ms, start=0, num=100)
        recovered = 0
        for job_id in expired:
            raw = await self.redis.hgetall(self._job(job_id))
            if not raw:
                await self.redis.zrem(processing, job_id)
                continue
            if "token" not in raw:
                continue  # finished between the two reads
            outcome = await self.fail(
                _decode(raw),
                raw["token"],
                "LeaseExpired: the worker stopped or stalled while running this job",
                only_if_expired=True,
            )
            recovered += outcome is not None
        return recovered

    # ---- inspection and management ----------------------------------------

    async def ping(self) -> bool:
        return bool(await self.redis.ping())

    async def get_job(self, job_id: str) -> dict[str, Any] | None:
        raw = await self.redis.hgetall(self._job(job_id))
        return _decode(raw) if raw else None

    async def queue_names(self) -> list[str]:
        known = await self.redis.smembers(self._key("queues"))
        return sorted(set(known) | set(self.settings.worker_queues))

    async def queue_stats(self) -> list[dict[str, Any]]:
        stats = []
        for queue in await self.queue_names():
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.llen(self._q(queue, "ready"))
                pipe.zcard(self._q(queue, "delayed"))
                pipe.zcard(self._q(queue, "processing"))
                pipe.zcard(self._q(queue, "dead"))
                pipe.hgetall(self._q(queue, "stats"))
                ready, delayed, processing, dead, counters = await pipe.execute()
            stats.append(
                {
                    "queue": queue,
                    "ready": ready,
                    "delayed": delayed,
                    "processing": processing,
                    "dead": dead,
                    "concurrency_limit": self.settings.queue_limits.get(queue),
                    "totals": {name: int(counters.get(name, 0)) for name in COUNTERS},
                }
            )
        return stats

    async def list_dead(self, queue: str, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        ids = await self.redis.zrevrange(self._q(queue, "dead"), offset, offset + limit - 1)
        jobs = [await self.get_job(job_id) for job_id in ids]
        return [job for job in jobs if job]

    async def retry_dead(self, job_id: str) -> bool:
        queue = await self.redis.hget(self._job(job_id), "queue")
        if queue is None:
            return False
        keys = [self._job(job_id), self._q(queue, "dead"), self._q(queue, "ready")]
        return bool(await self._retry_dead(keys=keys, args=[job_id]))

    async def retry_all_dead(self, queue: str, limit: int = 1000) -> int:
        ids = await self.redis.zrange(self._q(queue, "dead"), 0, limit - 1)
        return sum([await self.retry_dead(job_id) for job_id in ids])

    async def delete_dead(self, job_id: str) -> bool:
        queue = await self.redis.hget(self._job(job_id), "queue")
        if queue is None:
            return False
        keys = [self._job(job_id), self._q(queue, "dead")]
        return bool(await self._delete_dead(keys=keys, args=[job_id]))

    async def cancel(self, job_id: str) -> bool:
        queue = await self.redis.hget(self._job(job_id), "queue")
        if queue is None:
            return False
        keys = [self._job(job_id), self._q(queue, "ready"), self._q(queue, "delayed")]
        return bool(await self._cancel(keys=keys, args=[job_id, self.settings.result_ttl]))

    # ---- worker registry ---------------------------------------------------

    async def register_worker(self, worker_id: str, info: dict[str, Any], ttl: int = 15) -> None:
        key = self._key("worker", worker_id)
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(key, mapping=info)
            pipe.expire(key, ttl)
            pipe.sadd(self._key("workers"), worker_id)
            await pipe.execute()

    async def unregister_worker(self, worker_id: str) -> None:
        await self.redis.delete(self._key("worker", worker_id))
        await self.redis.srem(self._key("workers"), worker_id)

    async def list_workers(self) -> list[dict[str, Any]]:
        workers = []
        for worker_id in sorted(await self.redis.smembers(self._key("workers"))):
            info = await self.redis.hgetall(self._key("worker", worker_id))
            if info:
                workers.append({"id": worker_id, **info})
            else:
                await self.redis.srem(self._key("workers"), worker_id)
        return workers
