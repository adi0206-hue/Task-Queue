"""Task registration. A task is an async function plus its default policies."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel

from app.config import Settings


class PermanentError(Exception):
    """Raise from a task when retrying cannot help; the job goes straight to the DLQ."""


@dataclass(frozen=True)
class JobContext:
    job_id: str
    attempt: int  # starts at 1
    settings: Settings


Handler = Callable[[Any, JobContext], Awaitable[Any]]


@dataclass(frozen=True)
class TaskSpec:
    name: str
    handler: Handler
    payload_model: type[BaseModel]
    queue: str
    max_retries: int
    timeout_seconds: float
    backoff_base_seconds: float
    backoff_max_seconds: float


TASKS: dict[str, TaskSpec] = {}


def task(
    name: str,
    payload_model: type[BaseModel],
    *,
    queue: str = "default",
    max_retries: int = 3,
    timeout_seconds: float = 30,
    backoff_base_seconds: float = 2,
    backoff_max_seconds: float = 300,
) -> Callable[[Handler], Handler]:
    def decorator(handler: Handler) -> Handler:
        if name in TASKS:
            raise ValueError(f"task {name!r} is already registered")
        TASKS[name] = TaskSpec(
            name,
            handler,
            payload_model,
            queue,
            max_retries,
            timeout_seconds,
            backoff_base_seconds,
            backoff_max_seconds,
        )
        return handler

    return decorator
