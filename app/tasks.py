"""The jobs this system can run.

Handlers must not block the event loop (that would also stall lease heartbeats),
so blocking work such as SMTP and file writing runs in a thread.

Delivery is at-least-once: a job can run again after a crash, so handlers
should be safe to repeat.
"""

import asyncio
import csv
import json
import logging
import os
import smtplib
import ssl
import uuid
from email.message import EmailMessage
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.config import Settings
from app.registry import JobContext, PermanentError, task

log = logging.getLogger(__name__)


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid")


# ---- email ----------------------------------------------------------------


class EmailPayload(Payload):
    to: str = Field(pattern=r"^[^@\s,;<>]+@[^@\s,;<>]+\.[^@\s,;<>]+$", max_length=254)
    subject: str = Field(min_length=1, max_length=200, pattern=r"^[^\r\n]+$")
    body: str = Field(max_length=100_000)


def _deliver(message: EmailMessage, settings: Settings) -> None:
    with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=10) as smtp:
        if settings.smtp_starttls:
            smtp.starttls(context=ssl.create_default_context())
        if settings.smtp_user:
            smtp.login(settings.smtp_user, settings.smtp_password)
        smtp.send_message(message)


@task("send_email", EmailPayload, queue="emails", max_retries=5, timeout_seconds=30)
async def send_email(payload: EmailPayload, ctx: JobContext) -> dict[str, Any]:
    if not ctx.settings.smtp_host:
        log.info("dry run: email to %s not sent (SMTP_HOST is unset)", payload.to)
        return {"sent": False, "dry_run": True, "to": payload.to}

    message = EmailMessage()
    message["From"] = ctx.settings.mail_from
    message["To"] = payload.to
    message["Subject"] = payload.subject
    # Stable across retries, so mail systems can spot a repeat delivery.
    message["Message-ID"] = f"<{ctx.job_id}@taskqueue.local>"
    message.set_content(payload.body)

    try:
        await asyncio.to_thread(_deliver, message, ctx.settings)
    except smtplib.SMTPRecipientsRefused as exc:
        if all(code >= 500 for code, _ in exc.recipients.values()):
            raise PermanentError(f"recipient refused: {payload.to}") from exc
        raise
    except smtplib.SMTPResponseException as exc:
        # 5xx replies are permanent; 4xx and network errors are worth retrying.
        if exc.smtp_code >= 500:
            raise PermanentError(f"SMTP {exc.smtp_code}: {exc.smtp_error!r}") from exc
        raise
    return {"sent": True, "to": payload.to}


# ---- data export ------------------------------------------------------------

Cell = str | int | float | bool | None


class ExportPayload(Payload):
    format: Literal["csv", "json"] = "csv"
    rows: list[dict[str, Cell]] | None = Field(default=None, min_length=1, max_length=10_000)
    sample_rows: int | None = Field(default=None, ge=1, le=100_000)

    @model_validator(mode="after")
    def exactly_one_source(self) -> "ExportPayload":
        if (self.rows is None) == (self.sample_rows is None):
            raise ValueError("provide exactly one of 'rows' or 'sample_rows'")
        if self.rows is not None and not any(self.rows):
            raise ValueError("'rows' must contain at least one column")
        return self


def _safe_cell(value: Cell) -> Cell:
    """Stop spreadsheet apps from running text cells as formulas (CSV injection)."""
    if isinstance(value, str) and value.startswith(("=", "+", "-", "@", "\t", "\r")):
        return "'" + value
    return value


def _write_export(payload: ExportPayload, target: Path) -> int:
    rows = payload.rows or [
        {"id": i, "name": f"user-{i}", "score": (i * 37) % 101}
        for i in range(1, (payload.sample_rows or 0) + 1)
    ]
    target.parent.mkdir(parents=True, exist_ok=True)
    # Write to a temporary file first so a half-written export is never visible.
    temp = target.with_name(f"{target.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temp.open("w", newline="", encoding="utf-8") as handle:
            if payload.format == "json":
                json.dump(rows, handle)
            else:
                columns = list(dict.fromkeys(key for row in rows for key in row))
                writer = csv.writer(handle)
                writer.writerow([_safe_cell(c) for c in columns])
                writer.writerows([_safe_cell(row.get(c)) for c in columns] for row in rows)
        os.replace(temp, target)
    finally:
        temp.unlink(missing_ok=True)
    return len(rows)


@task("export_data", ExportPayload, queue="exports", max_retries=3, timeout_seconds=120)
async def export_data(payload: ExportPayload, ctx: JobContext) -> dict[str, Any]:
    target = Path(ctx.settings.export_dir) / f"{ctx.job_id}.{payload.format}"
    count = await asyncio.to_thread(_write_export, payload, target)
    return {
        "file": target.name,
        "rows": count,
        "bytes": target.stat().st_size,
        "download_url": f"/jobs/{ctx.job_id}/download",
    }


# ---- demo tasks, for trying out concurrency, retries and the DLQ -------------


class SleepPayload(Payload):
    seconds: float = Field(ge=0, le=300)


@task("sleep", SleepPayload, timeout_seconds=60)
async def sleep(payload: SleepPayload, ctx: JobContext) -> dict[str, Any]:
    await asyncio.sleep(payload.seconds)
    return {"slept": payload.seconds}


class FlakyPayload(Payload):
    fail_times: int = Field(ge=0, le=100, description="how many attempts fail before success")


@task("flaky", FlakyPayload, max_retries=3, backoff_base_seconds=1)
async def flaky(payload: FlakyPayload, ctx: JobContext) -> dict[str, Any]:
    if ctx.attempt <= payload.fail_times:
        raise RuntimeError(f"simulated failure on attempt {ctx.attempt}")
    return {"succeeded_on_attempt": ctx.attempt}
