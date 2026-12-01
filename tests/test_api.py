import httpx
import pytest

from app.api import create_app
from app.broker import Broker
from app.config import Settings
from tests.conftest import wait_for_state


def client_for(broker, **headers):
    transport = httpx.ASGITransport(app=create_app(broker))
    return httpx.AsyncClient(transport=transport, base_url="http://test", headers=headers)


@pytest.fixture
async def client(broker):
    async with client_for(broker) as value:
        yield value


async def submit(client, task, payload, **options):
    response = await client.post("/jobs", json={"task": task, "payload": payload, **options})
    assert response.status_code == 202, response.text
    return response.json()["id"]


async def test_health_and_tasks(client):
    assert (await client.get("/health")).json()["status"] == "ok"
    names = {t["task"] for t in (await client.get("/tasks")).json()}
    assert {"send_email", "export_data"} <= names


@pytest.mark.parametrize(
    "body",
    [
        {"task": "nope", "payload": {}},
        {"task": "sleep", "payload": {"seconds": "abc"}},
        {"task": "sleep", "payload": {"seconds": 1, "extra": 1}},
        {"task": "sleep", "payload": {"seconds": 1}, "max_retries": -1},
        {"task": "export_data", "payload": {}},
        {"task": "send_email", "payload": {"to": "a@b.com", "subject": "x\r\nBcc: z", "body": ""}},
        {"task": "send_email", "payload": {"to": "a@b.com,c@d.com", "subject": "x", "body": ""}},
    ],
)
async def test_bad_submissions_are_rejected(client, broker, body):
    assert (await client.post("/jobs", json=body)).status_code == 422
    assert all(q["ready"] == 0 for q in await broker.queue_stats())


async def test_submit_run_and_download(client, broker, start_worker):
    job_id = await submit(client, "export_data", {"sample_rows": 3})
    assert (await client.get(f"/jobs/{job_id}/download")).status_code == 409
    start_worker(broker)
    await wait_for_state(broker, job_id, "succeeded")
    job = (await client.get(f"/jobs/{job_id}")).json()
    assert job["result"]["rows"] == 3 and "token" not in job
    download = await client.get(job["result"]["download_url"])
    assert download.status_code == 200
    assert download.text.splitlines()[0] == "id,name,score"


async def test_dead_letter_endpoints(client, broker):
    async def run_and_fail():
        job, token = await broker.claim("default", "manual")
        assert await broker.fail(job, token, "boom") == "dead"

    job_id = await submit(client, "flaky", {"fail_times": 99}, max_retries=0)
    await run_and_fail()
    [dead] = (await client.get("/queues/default/dead")).json()
    assert dead["id"] == job_id
    assert (await client.post("/queues/default/dead/retry")).json() == {"requeued": 1}
    assert (await client.post(f"/dead/{job_id}/retry")).status_code == 404
    await run_and_fail()
    assert (await client.delete(f"/dead/{job_id}")).status_code == 204
    assert (await client.get(f"/jobs/{job_id}")).status_code == 404


async def test_empty_cells_survive_submission(client, broker, start_worker):
    rows = [{"a": 1, "b": None}, {"a": 2, "b": None}]
    job_id = await submit(client, "export_data", {"rows": rows})
    start_worker(broker)
    await wait_for_state(broker, job_id, "succeeded")
    text = (await client.get(f"/jobs/{job_id}/download")).text
    assert text.splitlines() == ["a,b", "1,", "2,"]


async def test_cancel_endpoint(client):
    job_id = await submit(client, "sleep", {"seconds": 1}, delay_seconds=60)
    assert (await client.delete(f"/jobs/{job_id}")).status_code == 200
    assert (await client.delete(f"/jobs/{job_id}")).status_code == 409
    assert (await client.delete("/jobs/" + "0" * 32)).status_code == 404


async def test_monitoring(client):
    await submit(client, "sleep", {"seconds": 0})
    default = next(q for q in (await client.get("/queues")).json() if q["queue"] == "default")
    assert default["ready"] == 1 and default["totals"]["enqueued"] == 1
    metrics = (await client.get("/metrics")).text
    assert 'taskqueue_jobs{queue="default",state="ready"} 1' in metrics
    assert (await client.get("/workers")).json() == []


async def test_api_key(make_broker):
    broker = make_broker(api_key="s3cret")
    async with client_for(broker) as anonymous:
        assert (await anonymous.get("/queues")).status_code == 401
        assert (await anonymous.get("/health")).status_code == 200
    async with client_for(broker, **{"X-API-Key": "s3cret"}) as authorised:
        assert (await authorised.get("/queues")).status_code == 200


async def test_dashboard_is_served_without_an_api_key(make_broker):
    broker = make_broker(api_key="s3cret")
    async with client_for(broker) as anonymous:
        page = await anonymous.get("/ui/")
        assert page.status_code == 200 and "text/html" in page.headers["content-type"]
        for asset in ("app.js", "style.css"):
            assert (await anonymous.get(f"/ui/{asset}")).status_code == 200
        root = await anonymous.get("/", follow_redirects=False)
        assert root.status_code in (302, 307) and root.headers["location"] == "/ui/"
        assert (await anonymous.get("/queues")).status_code == 401  # data stays protected


async def test_redis_outage_returns_503():
    broker = Broker(Settings(redis_url="redis://127.0.0.1:1/0"))
    async with client_for(broker) as value:
        assert (await value.get("/health")).status_code == 503
    await broker.close()
