"""Tests run against a real Redis server (TEST_REDIS_URL, default database 15)."""

import asyncio
import os
import uuid

import pytest

from app.broker import Broker
from app.config import Settings
from app.worker import Worker

REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")


@pytest.fixture
async def make_broker(tmp_path):
    """Build brokers that share one throwaway key prefix, removed after the test."""
    prefix = f"test-{uuid.uuid4().hex}"
    brokers: list[Broker] = []

    def factory(**overrides) -> Broker:
        options = {
            "redis_url": REDIS_URL,
            "key_prefix": prefix,
            "poll_interval": 0.02,
            "lease_seconds": 5,
            "export_dir": str(tmp_path),
        }
        broker = Broker(Settings(**(options | overrides)))
        brokers.append(broker)
        return broker

    yield factory

    cleaner = factory()
    async for key in cleaner.redis.scan_iter(f"{prefix}:*"):
        await cleaner.redis.delete(key)
    for broker in brokers:
        await broker.close()


@pytest.fixture
def broker(make_broker) -> Broker:
    return make_broker()


@pytest.fixture
async def start_worker():
    running: list[tuple[Worker, asyncio.Task]] = []

    def factory(broker: Broker) -> Worker:
        worker = Worker(broker)
        running.append((worker, asyncio.create_task(worker.run())))
        return worker

    yield factory

    for worker, _ in running:
        worker.stop()
    await asyncio.wait_for(asyncio.gather(*(job for _, job in running)), 30)


async def wait_for_state(broker: Broker, job_id: str, *states: str, timeout: float = 10) -> dict:
    async with asyncio.timeout(timeout):
        while True:
            job = await broker.get_job(job_id)
            if job and job["state"] in states:
                return job
            await asyncio.sleep(0.02)
