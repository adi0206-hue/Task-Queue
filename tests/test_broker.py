import asyncio

from app.broker import backoff_seconds


async def stats(broker, queue="default"):
    return next(s for s in await broker.queue_stats() if s["queue"] == queue)


def test_backoff_grows_and_is_capped():
    for attempt, ceiling in ((1, 2), (2, 4), (3, 8), (20, 60), (10_000, 60)):
        delay = backoff_seconds(attempt, base=2, maximum=60)
        assert ceiling / 2 <= delay <= ceiling


async def test_claims_are_fifo(broker):
    first, _ = await broker.enqueue("sleep", {"seconds": 0})
    second, _ = await broker.enqueue("sleep", {"seconds": 0})
    assert (await broker.claim("default", "w"))[0]["id"] == first
    assert (await broker.claim("default", "w"))[0]["id"] == second
    assert await broker.claim("default", "w") is None


async def test_concurrent_claims_never_duplicate(broker):
    ids = {(await broker.enqueue("sleep", {"seconds": 0}))[0] for _ in range(50)}
    claims = await asyncio.gather(*(broker.claim("default", f"w{i}") for i in range(120)))
    claimed = [job["id"] for job, _ in filter(None, claims)]
    assert len(claimed) == 50
    assert set(claimed) == ids


async def test_queue_limit_applies_across_workers(make_broker):
    broker = make_broker(queue_limits={"default": 2})
    for _ in range(5):
        await broker.enqueue("sleep", {"seconds": 0})
    claims = await asyncio.gather(*(broker.claim("default", f"w{i}") for i in range(5)))
    held = list(filter(None, claims))
    assert len(held) == 2
    await broker.complete(*held[0], result=None)
    assert await broker.claim("default", "w") is not None
    assert await broker.claim("default", "w") is None


async def test_idempotency_key(broker):
    first = await broker.enqueue("sleep", {"seconds": 0}, idempotency_key="k")
    second = await broker.enqueue("sleep", {"seconds": 0}, idempotency_key="k")
    assert first[1] is True and second == (first[0], False)
    assert (await stats(broker))["ready"] == 1


async def test_idempotency_key_is_reusable_once_job_is_gone(broker):
    first, _ = await broker.enqueue("sleep", {"seconds": 0}, max_retries=0, idempotency_key="k")
    job, token = await broker.claim("default", "w")
    await broker.fail(job, token, "boom")
    await broker.delete_dead(first)
    second, created = await broker.enqueue("sleep", {"seconds": 0}, idempotency_key="k")
    assert created and second != first


async def test_delayed_job_waits_until_due(broker):
    job_id, _ = await broker.enqueue("sleep", {"seconds": 0}, delay_seconds=0.2)
    assert await broker.promote_due("default") == 0
    assert await broker.claim("default", "w") is None
    await asyncio.sleep(0.25)
    assert await broker.promote_due("default") == 1
    assert (await broker.claim("default", "w"))[0]["id"] == job_id


async def test_retries_then_dead_letters_then_requeues(broker):
    job_id, _ = await broker.enqueue(
        "sleep", {"seconds": 0}, max_retries=1, backoff_base_seconds=0.05
    )
    job, token = await broker.claim("default", "w")
    assert await broker.fail(job, token, "first") == "retrying"
    await asyncio.sleep(0.1)
    await broker.promote_due("default")
    job, token = await broker.claim("default", "w")
    assert job["attempts"] == 2
    assert await broker.fail(job, token, "second") == "dead"

    [dead] = await broker.list_dead("default")
    assert dead["id"] == job_id and dead["last_error"] == "second"
    assert await broker.redis.ttl(broker._job(job_id)) == -1  # dead jobs never expire

    assert await broker.retry_dead(job_id)
    assert not await broker.retry_dead(job_id)
    assert (await broker.claim("default", "w"))[0]["attempts"] == 1


async def test_permanent_failure_skips_retries(broker):
    await broker.enqueue("sleep", {"seconds": 0}, max_retries=10)
    job, token = await broker.claim("default", "w")
    assert await broker.fail(job, token, "bad input", permanent=True) == "dead"


async def test_expired_lease_is_recovered_and_old_worker_is_rejected(make_broker):
    broker = make_broker(lease_seconds=0.1)
    job_id, _ = await broker.enqueue("sleep", {"seconds": 0}, backoff_base_seconds=0.01)
    stale_job, stale_token = await broker.claim("default", "crashed")
    assert await broker.reap_expired("default") == 0
    await asyncio.sleep(0.15)
    assert await broker.reap_expired("default") == 1
    await asyncio.sleep(0.05)
    await broker.promote_due("default")
    job, token = await broker.claim("default", "healthy")

    # The original worker wakes up late: none of its writes may take effect.
    assert not await broker.heartbeat(stale_job, stale_token)
    assert not await broker.complete(stale_job, stale_token, "stale")
    assert await broker.fail(stale_job, stale_token, "stale") is None
    assert not await broker.release(stale_job, stale_token)

    assert await broker.complete(job, token, "fresh")
    assert (await broker.get_job(job_id))["result"] == "fresh"


async def test_heartbeat_keeps_the_lease_alive(make_broker):
    broker = make_broker(lease_seconds=0.3)
    await broker.enqueue("sleep", {"seconds": 0})
    job, token = await broker.claim("default", "w")
    for _ in range(4):
        await asyncio.sleep(0.1)
        assert await broker.heartbeat(job, token)
    assert await broker.reap_expired("default") == 0


async def test_release_does_not_use_up_an_attempt(broker):
    job_id, _ = await broker.enqueue("sleep", {"seconds": 0})
    job, token = await broker.claim("default", "w")
    assert await broker.release(job, token)
    stored = await broker.get_job(job_id)
    assert stored["state"] == "pending" and stored["attempts"] == 0


async def test_cancel(broker):
    pending, _ = await broker.enqueue("sleep", {"seconds": 0})
    delayed, _ = await broker.enqueue("sleep", {"seconds": 0}, delay_seconds=60)
    assert await broker.cancel(pending) and await broker.cancel(delayed)
    assert await broker.claim("default", "w") is None
    assert (await stats(broker))["delayed"] == 0

    await broker.enqueue("sleep", {"seconds": 0})
    job, _ = await broker.claim("default", "w")
    assert not await broker.cancel(job["id"])


async def test_finished_jobs_expire(broker):
    await broker.enqueue("sleep", {"seconds": 0})
    job, token = await broker.claim("default", "w")
    await broker.complete(job, token, None)
    assert 0 < await broker.redis.ttl(broker._job(job["id"])) <= broker.settings.result_ttl
