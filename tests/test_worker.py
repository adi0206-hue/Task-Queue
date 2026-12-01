import asyncio
import csv
import socketserver
import threading
from pathlib import Path

import pytest

from tests.conftest import wait_for_state


async def test_success(broker, start_worker):
    job_id, _ = await broker.enqueue("sleep", {"seconds": 0})
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "succeeded")
    assert job["result"] == {"slept": 0}


async def test_retries_until_success(broker, start_worker):
    job_id, _ = await broker.enqueue("flaky", {"fail_times": 2}, backoff_base_seconds=0.02)
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "succeeded")
    assert job["attempts"] == 3


async def test_exhausted_retries_go_to_dlq(broker, start_worker):
    job_id, _ = await broker.enqueue(
        "flaky", {"fail_times": 99}, max_retries=2, backoff_base_seconds=0.02
    )
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "dead")
    assert job["attempts"] == 3 and "simulated failure" in job["last_error"]


@pytest.mark.parametrize(
    ("task", "payload", "message"),
    [("missing", {}, "unknown task"), ("sleep", {"seconds": -1}, "invalid payload")],
)
async def test_unrunnable_jobs_are_not_retried(broker, start_worker, task, payload, message):
    job_id, _ = await broker.enqueue(task, payload)
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "dead")
    assert job["attempts"] == 1 and message in job["last_error"]


async def test_timeout(broker, start_worker):
    job_id, _ = await broker.enqueue(
        "sleep", {"seconds": 30}, timeout_seconds=0.1, max_retries=0
    )
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "dead")
    assert job["last_error"].startswith("Timeout")


async def test_long_job_outlives_its_lease_thanks_to_heartbeats(make_broker, start_worker):
    broker = make_broker(lease_seconds=0.3)
    job_id, _ = await broker.enqueue("sleep", {"seconds": 1.2})
    start_worker(broker)
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "succeeded")
    assert job["attempts"] == 1


async def test_concurrency_is_bounded_per_queue(make_broker, start_worker):
    broker = make_broker(queue_limits={"default": 3}, worker_concurrency=5)
    ids = [(await broker.enqueue("sleep", {"seconds": 0.15}))[0] for _ in range(12)]
    start_worker(broker)
    start_worker(broker)
    peak = 0
    async with asyncio.timeout(15):
        while True:
            entry = next(s for s in await broker.queue_stats() if s["queue"] == "default")
            peak = max(peak, entry["processing"])
            if entry["totals"]["succeeded"] == len(ids):
                break
            await asyncio.sleep(0.01)
    assert peak == 3


async def test_graceful_shutdown_returns_unfinished_job(make_broker, start_worker):
    broker = make_broker(shutdown_grace=0.1)
    job_id, _ = await broker.enqueue("sleep", {"seconds": 30})
    worker = start_worker(broker)
    await wait_for_state(broker, job_id, "running")
    worker.stop()
    job = await wait_for_state(broker, job_id, "pending")
    assert job["attempts"] == 0


async def test_graceful_shutdown_lets_short_jobs_finish(broker, start_worker):
    job_id, _ = await broker.enqueue("sleep", {"seconds": 0.3})
    worker = start_worker(broker)
    await wait_for_state(broker, job_id, "running")
    worker.stop()
    await wait_for_state(broker, job_id, "succeeded")


async def test_csv_export_neutralises_formulas(broker, start_worker):
    rows = [{"name": "=HYPERLINK(1)", "n": -5}, {"name": "Asha", "extra": "x,y"}]
    job_id, _ = await broker.enqueue("export_data", {"rows": rows}, queue="exports")
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "succeeded")
    path = Path(broker.settings.export_dir) / job["result"]["file"]
    with path.open(newline="") as handle:
        assert list(csv.reader(handle)) == [
            ["name", "n", "extra"],
            ["'=HYPERLINK(1)", "-5", ""],
            ["Asha", "", "x,y"],
        ]
    assert not list(path.parent.glob("*.tmp"))


class FakeSMTP(socketserver.ThreadingTCPServer):
    """Just enough SMTP to receive a message, optionally rejecting recipients."""

    daemon_threads = True

    def __init__(self, rcpt_reply: bytes):
        self.messages: list[bytes] = []
        self.rcpt_reply = rcpt_reply
        super().__init__(("127.0.0.1", 0), self.Session)

    class Session(socketserver.StreamRequestHandler):
        def handle(self):
            self.wfile.write(b"220 fake\r\n")
            while line := self.rfile.readline():
                command = line[:4].upper()
                if command == b"DATA":
                    self.wfile.write(b"354 go\r\n")
                    body = b""
                    while (chunk := self.rfile.readline()) not in (b".\r\n", b""):
                        body += chunk
                    self.server.messages.append(body)
                    self.wfile.write(b"250 ok\r\n")
                elif command == b"RCPT":
                    self.wfile.write(self.server.rcpt_reply)
                elif command == b"QUIT":
                    self.wfile.write(b"221 bye\r\n")
                    return
                else:
                    self.wfile.write(b"250 ok\r\n")


@pytest.fixture
def smtp_server():
    servers = []

    def factory(rcpt_reply: bytes = b"250 ok\r\n") -> FakeSMTP:
        server = FakeSMTP(rcpt_reply)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        return server

    yield factory
    for server in servers:
        server.shutdown()
        server.server_close()


EMAIL = {"to": "asha@example.com", "subject": "Hi", "body": "Hello there"}


async def test_email_is_delivered(make_broker, start_worker, smtp_server):
    server = smtp_server()
    broker = make_broker(smtp_host="127.0.0.1", smtp_port=server.server_address[1])
    job_id, _ = await broker.enqueue("send_email", EMAIL, queue="emails")
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "succeeded")
    assert job["result"]["sent"] is True
    assert b"Subject: Hi" in server.messages[0] and b"Hello there" in server.messages[0]


@pytest.mark.parametrize(
    ("reply", "attempts"), [(b"550 no such user\r\n", 1), (b"451 try later\r\n", 2)]
)
async def test_email_retries_only_temporary_errors(
    make_broker, start_worker, smtp_server, reply, attempts
):
    server = smtp_server(reply)
    broker = make_broker(smtp_host="127.0.0.1", smtp_port=server.server_address[1])
    job_id, _ = await broker.enqueue(
        "send_email", EMAIL, queue="emails", max_retries=1, backoff_base_seconds=0.02
    )
    start_worker(broker)
    job = await wait_for_state(broker, job_id, "dead")
    assert job["attempts"] == attempts


async def test_worker_registry(broker, start_worker):
    worker = start_worker(broker)
    async with asyncio.timeout(5):
        while not await broker.list_workers():
            await asyncio.sleep(0.02)
    assert (await broker.list_workers())[0]["id"] == worker.id
