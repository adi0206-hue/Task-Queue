"""REST API for submitting and monitoring jobs.

Run with:  uvicorn app.api:app
"""

import secrets
from contextlib import asynccontextmanager
from pathlib import Path as FilePath
from typing import Annotated, Any

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Path, Query, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from redis.exceptions import RedisError

import app.tasks  # noqa: F401  (importing registers the tasks)
from app.broker import Broker
from app.config import Settings
from app.registry import TASKS

JobId = Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")]
QueueName = Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,64}$")]


class SubmitJob(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "task": "send_email",
                    "payload": {"to": "asha@example.com", "subject": "Hello", "body": "Hi!"},
                }
            ]
        },
    )

    task: str
    payload: dict[str, Any]
    delay_seconds: float = Field(default=0, ge=0, le=30 * 86_400)
    max_retries: int | None = Field(default=None, ge=0, le=20)
    timeout_seconds: float | None = Field(default=None, gt=0, le=3600)
    backoff_base_seconds: float | None = Field(default=None, gt=0, le=3600)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=200)


class Submitted(BaseModel):
    id: str
    created: bool = Field(description="false if the idempotency key matched an existing job")
    state: str


def get_broker(request: Request) -> Broker:
    return request.app.state.broker


BrokerDep = Annotated[Broker, Depends(get_broker)]


def require_api_key(broker: BrokerDep, x_api_key: Annotated[str, Header()] = "") -> None:
    expected = broker.settings.api_key
    if expected and not secrets.compare_digest(x_api_key.encode(), expected.encode()):
        raise HTTPException(401, "missing or invalid X-API-Key header")


public = APIRouter()
router = APIRouter(dependencies=[Depends(require_api_key)])


@public.get("/health", tags=["monitoring"])
async def health(broker: BrokerDep) -> dict[str, str]:
    await broker.ping()
    return {"status": "ok", "redis": "ok"}


@router.get("/tasks", tags=["jobs"])
async def list_tasks() -> list[dict[str, Any]]:
    return [
        {
            "task": spec.name,
            "queue": spec.queue,
            "max_retries": spec.max_retries,
            "timeout_seconds": spec.timeout_seconds,
            "payload_schema": spec.payload_model.model_json_schema(),
        }
        for spec in TASKS.values()
    ]


@router.post("/jobs", status_code=202, tags=["jobs"])
async def submit_job(body: SubmitJob, broker: BrokerDep) -> Submitted:
    spec = TASKS.get(body.task)
    if spec is None:
        raise HTTPException(422, f"unknown task {body.task!r}; choose from {sorted(TASKS)}")
    try:
        payload = spec.payload_model.model_validate(body.payload)
    except ValidationError as exc:
        raise HTTPException(
            422, exc.errors(include_url=False, include_context=False, include_input=False)
        ) from exc

    def pick(override: Any, default: Any) -> Any:
        return default if override is None else override

    job_id, created = await broker.enqueue(
        spec.name,
        payload.model_dump(mode="json"),
        queue=spec.queue,
        max_retries=pick(body.max_retries, spec.max_retries),
        timeout_seconds=pick(body.timeout_seconds, spec.timeout_seconds),
        backoff_base_seconds=pick(body.backoff_base_seconds, spec.backoff_base_seconds),
        backoff_max_seconds=spec.backoff_max_seconds,
        delay_seconds=body.delay_seconds,
        idempotency_key=body.idempotency_key,
    )
    job = await broker.get_job(job_id)
    return Submitted(id=job_id, created=created, state=job["state"] if job else "unknown")


async def _require_job(broker: Broker, job_id: str) -> dict[str, Any]:
    job = await broker.get_job(job_id)
    if job is None:
        raise HTTPException(404, "job not found (finished jobs expire after a while)")
    return job


@router.get("/jobs/{job_id}", tags=["jobs"])
async def get_job(job_id: JobId, broker: BrokerDep) -> dict[str, Any]:
    return await _require_job(broker, job_id)


@router.delete("/jobs/{job_id}", tags=["jobs"])
async def cancel_job(job_id: JobId, broker: BrokerDep) -> dict[str, str]:
    await _require_job(broker, job_id)
    if not await broker.cancel(job_id):
        raise HTTPException(409, "only pending, scheduled or retrying jobs can be cancelled")
    return {"id": job_id, "state": "cancelled"}


@router.get("/jobs/{job_id}/download", tags=["jobs"])
async def download_export(job_id: JobId, broker: BrokerDep) -> FileResponse:
    job = await _require_job(broker, job_id)
    if job["task"] != "export_data" or job["state"] != "succeeded":
        raise HTTPException(409, "only a succeeded export_data job has a file")
    # The name is rebuilt from validated values, never taken from user input.
    suffix = "json" if job["payload"].get("format") == "json" else "csv"
    path = FilePath(broker.settings.export_dir) / f"{job_id}.{suffix}"
    if not path.is_file():
        raise HTTPException(404, "export file is no longer available")
    media = "application/json" if suffix == "json" else "text/csv"
    return FileResponse(path, media_type=media, filename=path.name)


@router.get("/queues", tags=["monitoring"])
async def queues(broker: BrokerDep) -> list[dict[str, Any]]:
    return await broker.queue_stats()


@router.get("/workers", tags=["monitoring"])
async def workers(broker: BrokerDep) -> list[dict[str, Any]]:
    return await broker.list_workers()


@router.get("/metrics", tags=["monitoring"], response_class=PlainTextResponse)
async def metrics(broker: BrokerDep) -> str:
    """Prometheus text format."""
    stats = await broker.queue_stats()
    lines = ["# TYPE taskqueue_jobs gauge"]
    for entry in stats:
        for state in ("ready", "delayed", "processing", "dead"):
            lines.append(f'taskqueue_jobs{{queue="{entry["queue"]}",state="{state}"}} {entry[state]}')
    lines.append("# TYPE taskqueue_events_total counter")
    for entry in stats:
        for event, count in entry["totals"].items():
            lines.append(f'taskqueue_events_total{{queue="{entry["queue"]}",event="{event}"}} {count}')
    lines.append("# TYPE taskqueue_workers gauge")
    lines.append(f"taskqueue_workers {len(await broker.list_workers())}")
    return "\n".join(lines) + "\n"


@router.get("/queues/{queue}/dead", tags=["dead-letter queue"])
async def list_dead(
    queue: QueueName,
    broker: BrokerDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[dict[str, Any]]:
    return await broker.list_dead(queue, limit, offset)


@router.post("/queues/{queue}/dead/retry", tags=["dead-letter queue"])
async def retry_all_dead(queue: QueueName, broker: BrokerDep) -> dict[str, int]:
    """Requeue up to 1000 dead jobs, oldest first."""
    return {"requeued": await broker.retry_all_dead(queue)}


@router.post("/dead/{job_id}/retry", tags=["dead-letter queue"])
async def retry_dead(job_id: JobId, broker: BrokerDep) -> dict[str, str]:
    if not await broker.retry_dead(job_id):
        raise HTTPException(404, "job is not in a dead-letter queue")
    return {"id": job_id, "state": "pending"}


@router.delete("/dead/{job_id}", status_code=204, tags=["dead-letter queue"])
async def delete_dead(job_id: JobId, broker: BrokerDep) -> None:
    if not await broker.delete_dead(job_id):
        raise HTTPException(404, "job is not in a dead-letter queue")


def create_app(broker: Broker | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        if broker is None:
            application.state.broker = Broker(Settings.from_env())
        yield
        if broker is None:
            await application.state.broker.close()

    application = FastAPI(title="Task Queue", version="1.0.0", lifespan=lifespan)
    if broker is not None:
        application.state.broker = broker

    @application.exception_handler(RedisError)
    async def redis_unavailable(_: Request, __: RedisError) -> JSONResponse:
        return JSONResponse({"detail": "redis is unavailable"}, status_code=503)

    application.include_router(public)
    application.include_router(router)

    # The dashboard is plain static files. It holds no data of its own: every call it
    # makes goes through the API routes above, which enforce the API key.
    @application.get("/", include_in_schema=False)
    async def dashboard_redirect() -> RedirectResponse:
        return RedirectResponse("/ui/")

    application.mount(
        "/ui", StaticFiles(directory=FilePath(__file__).parent / "static", html=True), name="ui"
    )
    return application


app = create_app()
