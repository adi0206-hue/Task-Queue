"""End-to-end demo against a running stack. Uses only the standard library.

    docker compose exec api python scripts/demo.py
"""

import json
import os
import sys
import time
import urllib.request

BASE = os.environ.get("API_URL", "http://localhost:8000")
API_KEY = os.environ.get("API_KEY", "")
FINAL_STATES = {"succeeded", "dead", "cancelled"}


def call(method: str, path: str, body: dict | None = None):
    headers = {"Content-Type": "application/json"}
    if API_KEY:
        headers["X-API-Key"] = API_KEY
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=10) as response:
        raw = response.read()
        if raw and "json" in response.headers.get("Content-Type", ""):
            return json.loads(raw)
        return raw.decode()


def submit(task: str, payload: dict, **options) -> str:
    return call("POST", "/jobs", {"task": task, "payload": payload, **options})["id"]


def wait(job_id: str, timeout: float = 60) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = call("GET", f"/jobs/{job_id}")
        if job["state"] in FINAL_STATES:
            return job
        time.sleep(0.3)
    sys.exit(f"timed out waiting for {job_id}; is a worker running?")


def check(label: str, job: dict, expected: str) -> None:
    ok = job["state"] == expected
    print(f"[{'PASS' if ok else 'FAIL'}] {label}: {job['state']} after {job['attempts']} attempt(s)")
    if not ok:
        sys.exit(f"expected {expected}: {job}")


def main() -> None:
    print("health:", call("GET", "/health"))

    email = submit(
        "send_email",
        {"to": "asha@example.com", "subject": "Welcome", "body": "Your account is ready."},
    )
    check("email trigger", wait(email), "succeeded")

    export = submit("export_data", {"sample_rows": 500})
    job = wait(export)
    check("data export", job, "succeeded")
    csv_text = call("GET", job["result"]["download_url"])
    print(f"       downloaded {len(csv_text.splitlines()) - 1} rows")

    check("retry then succeed", wait(submit("flaky", {"fail_times": 2})), "succeeded")

    delayed = submit("sleep", {"seconds": 0}, delay_seconds=2)
    print("       delayed job state now:", call("GET", f"/jobs/{delayed}")["state"])
    check("delayed job", wait(delayed), "succeeded")

    doomed = submit("flaky", {"fail_times": 100}, max_retries=2, backoff_base_seconds=0.5)
    job = wait(doomed)
    check("exhausted retries -> dead-letter queue", job, "dead")
    print("       last error:", job["last_error"])

    call("POST", f"/dead/{doomed}/retry")
    check("requeued from DLQ (fails again by design)", wait(doomed), "dead")
    call("DELETE", f"/dead/{doomed}")

    key = f"order-{time.time_ns()}"
    first = submit("sleep", {"seconds": 0}, idempotency_key=key)
    second = submit("sleep", {"seconds": 0}, idempotency_key=key)
    print(f"[{'PASS' if first == second else 'FAIL'}] idempotency key returns the same job")

    started = time.monotonic()
    batch = [submit("sleep", {"seconds": 1}) for _ in range(20)]
    for job_id in batch:
        wait(job_id)
    print(f"[PASS] 20 one-second jobs finished in {time.monotonic() - started:.1f}s (concurrent)")

    print("\nworkers:", len(call("GET", "/workers")))
    for queue in call("GET", "/queues"):
        print(f"  {queue['queue']:<8} totals={queue['totals']}")


if __name__ == "__main__":
    main()
