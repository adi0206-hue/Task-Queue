"""Runtime settings, read from environment variables."""

import os
from collections.abc import Mapping
from dataclasses import dataclass, field


def _parse_limits(raw: str) -> dict[str, int]:
    """Parse "emails=10,exports=2" into {"emails": 10, "exports": 2}."""
    limits: dict[str, int] = {}
    for item in filter(None, (part.strip() for part in raw.split(","))):
        queue, _, value = item.partition("=")
        limits[queue.strip()] = int(value)
    return limits


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    key_prefix: str = "tq"

    # Worker
    worker_queues: tuple[str, ...] = ("emails", "exports", "default")
    worker_concurrency: int = 5  # jobs run at once by ONE worker process
    queue_limits: dict[str, int] = field(default_factory=dict)  # cap across ALL workers
    lease_seconds: float = 30.0
    poll_interval: float = 0.2
    shutdown_grace: float = 20.0

    # Retention
    result_ttl: int = 86_400

    # Tasks
    export_dir: str = "./data/exports"
    smtp_host: str = ""  # empty means dry run: emails are logged, not sent
    smtp_port: int = 25
    smtp_user: str = ""
    smtp_password: str = ""
    smtp_starttls: bool = False
    mail_from: str = "noreply@example.com"

    # API
    api_key: str = ""  # empty disables authentication

    def __post_init__(self) -> None:
        if self.worker_concurrency < 1:
            raise ValueError("WORKER_CONCURRENCY must be at least 1")
        if self.lease_seconds <= 0 or self.poll_interval <= 0:
            raise ValueError("LEASE_SECONDS and POLL_INTERVAL must be positive")
        if not self.worker_queues:
            raise ValueError("WORKER_QUEUES must name at least one queue")
        if any(limit < 1 for limit in self.queue_limits.values()):
            raise ValueError("QUEUE_LIMITS values must be at least 1")

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        d = cls()
        queues = env.get("WORKER_QUEUES", ",".join(d.worker_queues))
        return cls(
            redis_url=env.get("REDIS_URL", d.redis_url),
            key_prefix=env.get("KEY_PREFIX", d.key_prefix),
            worker_queues=tuple(q.strip() for q in queues.split(",") if q.strip()),
            worker_concurrency=int(env.get("WORKER_CONCURRENCY", d.worker_concurrency)),
            queue_limits=_parse_limits(env.get("QUEUE_LIMITS", "")),
            lease_seconds=float(env.get("LEASE_SECONDS", d.lease_seconds)),
            poll_interval=float(env.get("POLL_INTERVAL", d.poll_interval)),
            shutdown_grace=float(env.get("SHUTDOWN_GRACE", d.shutdown_grace)),
            result_ttl=int(env.get("RESULT_TTL", d.result_ttl)),
            export_dir=env.get("EXPORT_DIR", d.export_dir),
            smtp_host=env.get("SMTP_HOST", d.smtp_host),
            smtp_port=int(env.get("SMTP_PORT", d.smtp_port)),
            smtp_user=env.get("SMTP_USER", d.smtp_user),
            smtp_password=env.get("SMTP_PASSWORD", d.smtp_password),
            smtp_starttls=env.get("SMTP_STARTTLS", "").lower() in {"1", "true", "yes"},
            mail_from=env.get("MAIL_FROM", d.mail_from),
            api_key=env.get("API_KEY", d.api_key),
        )
